#include <cstddef>
#include <iostream>
#include <memory>
#include <string>
#include <vector>
#include <sys/types.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <sys/fcntl.h>
#include <netinet/in.h>
#include <fcntl.h>
#include <unistd.h>

#include "replication_manager.hpp"
#include "message_types.hpp"
#include "resp_encoder.hpp"


int ReplicationManager::releaseMasterFd()
{
    int fd = master_fd_;
    master_fd_ = -1;
    return master_fd_;
}

bool ReplicationManager::isReplica() const
{
    return is_replica_;
}

std::string ReplicationManager::getMasterReplId() const
{
    return master_replid_;
}

ReplicationManager::ReplicationManager( uint64_t portno, 
                                        bool isreplica,
                                        std::string master_host, 
                                        uint64_t master_port):
                            self_port_(portno),
                            is_replica_(isreplica),
                            master_host_(master_host),
                            master_port_(master_port),
                            master_fd_(-1)
{

    if(master_host == "localhost")
        master_host_ = "127.0.0.1";

    master_replid_ = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
    master_repl_offset_ = 0;
}

std::string ReplicationManager::getReplicationInfo() const
{
    std::string response;

    if(isReplica())
        response = "role:slave";
    else
        response = "role:master";

    response += "\r\nmaster_replid:" ;
    response +=  master_replid_ + "\r\n";
    response += "master_repl_offset:" + std::to_string(master_repl_offset_);

    return response;
}

/*
bool ReplicationManager::setReplica(ClientConnection& client)
{
    if(!client.setAsReplica())
        return false;

    return true;
}
*/

bool ReplicationManager::hasReplica()
{
    return (replica.lock() != nullptr);
}

bool ReplicationManager::sendToReplica(const std::vector<std::string>& cmd)
{
    if(auto replica_server = replica.lock())
    {
        //std::string msg = RESPEncoder::encodeMsgArray(cmd);
        CommandResult msg; 
        msg.result_array = cmd;
        msg.type = MsgType::ARRAY;
        //std::cout << cmd.size() << std::endl;

        return replica_server->handleResponse(msg);
    }
    return false;
}

bool ReplicationManager::sendCmdToMaster(const std::string& msg, const std::string& expected_response,std::size_t end_idx = 0)
{
    std::string response;
    if(!sentToMaster(msg))
        return false;
    if(!receiveFromMaster(response) )
        return false;

    //std::cout << response << std::endl;

    if( (end_idx) && (response.size() >= end_idx) )
        return (response.substr(0,end_idx) == expected_response);
    
    return (response == expected_response);
}

bool ReplicationManager::connectToMaster()
{
    struct addrinfo* results = nullptr;
    struct addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;

    std::string port_name = std::to_string(master_port_);

    int status = getaddrinfo(master_host_.c_str(),port_name.c_str(), &hints, &results);

    if(status != 0)
    {
        std::cerr << "failed to resolve host address: " << gai_strerror(status) << std::endl;
        return false;
    }

    //std::cout << status << std::endl;

    for(struct addrinfo* addr = results; addr!= nullptr; addr = addr->ai_next)
    {
        master_fd_ = socket(addr->ai_family, addr->ai_socktype, addr->ai_protocol);

        if(master_fd_ < 0)
            continue;

        if(connect(master_fd_, addr->ai_addr,addr->ai_addrlen) == 0)
            break;

        close(master_fd_);
        master_fd_ = -1;
    }

    //std::cout << master_fd_ << std::endl;

    freeaddrinfo(results);

    if(master_fd_ < 0)
        return false;

    return performHandshake();
}

bool ReplicationManager::performHandshake()
{
    // send and validate PING msg first
    if(!sendCmdToMaster("*1\r\n$4\r\nPING\r\n", "+PONG\r\n"))
        return false;

    // send REPL config command 1 now :
    std::string repl_cmd = RESPEncoder::encodeMsgArray({"REPLCONF", "listening-port",std::to_string(self_port_)});
    if(!sendCmdToMaster(repl_cmd, "+OK\r\n"))
        return false;

    // send REPL config command 2 now :
    repl_cmd = RESPEncoder::encodeMsgArray({"REPLCONF", "capa", "psync2"});
    if(!sendCmdToMaster(repl_cmd, "+OK\r\n")) 
        return false;

    // send PSYNC cmd now
    std::string psync_cmd  =RESPEncoder::encodeMsgArray({"PSYNC", "?", "-1"});
    if(!sendCmdToMaster(psync_cmd, "+FULLRESYNC", 11))
        return false;

    // get rdb snapshot
    if(!receiveRDBSnapshot())
        return false;

    // register this as master connection 
    
    return true;
}

bool ReplicationManager::sentToMaster(const std::string& encoded_msg)
{
    if(master_fd_ < 0)
        return false;

    ssize_t sent = send(master_fd_,encoded_msg.data(),encoded_msg.size(),0);

    return (sent == static_cast<ssize_t>(encoded_msg.size()));
}

bool ReplicationManager::receiveFromMaster(std::string& response)
{
    char buffer[1024];
    ssize_t received = recv(master_fd_,buffer,sizeof(buffer),0);

    //std::cout << received << "  " << buffer << std::endl;

    if( received ==0 )
        return false;

    if(received < 0 )
    {
        if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)
            return true;

        std::cerr << "Receive failed!" << std::endl;
            return false;
    }

    response.assign(buffer,received);
    return true;
}

bool ReplicationManager::receiveRDBSnapshot()
{
    if(!isReplica())
        return false;

    std::string response;

    if (receiveFromMaster(response))
    {
        //std::cout << response << std::endl;
        // TODO: what to do with received rdb file
        //std::cout << "****" << response.size() << std::endl;
    }
    return true;
}

std::string ReplicationManager::getRDBSnapshot()
{
    if(isReplica())
        return {false};

    std::string binary_rdb_snapshot;
    binary_rdb_snapshot.reserve(hex_rdb_snaphot.size());

    for(std::size_t i=0; i<hex_rdb_snaphot.size(); i+=2)
    {
        unsigned int byte = std::stoi(hex_rdb_snaphot.substr(i,2), nullptr,16);
        binary_rdb_snapshot.push_back(static_cast<char>(byte));
    }

    //std::cout << binary_rdb_snapshot.size() << std::endl;
    return binary_rdb_snapshot;
}

bool ReplicationManager::sendFullResync(ClientConnection& client)
{
    if(isReplica())
        return false;

    // complete rdb resync
    std::string result = "FULLRESYNC " + getMasterReplId() + " 0";

    if(!client.handleResponse(simpleResponseMsg(result)) )
        return false;
    
    // TODO: first make client as replica ClientConnection here and then send throguh it
    std::string rdb_ = getRDBSnapshot();
    
    if(rdb_.empty())
        return false;

    std::string rdb_msg = "$" + std::to_string(rdb_.length()) + "\r\n" + rdb_;

    if(client.handleResponse(rawResponseMsg(rdb_msg)))
    {
        if(client.setAsReplica())
        {
            replica = client.getClientSharedRef();
            return true;
        }
    }

    return false;
}


bool ReplicationManager::registerReplicaServer(std::shared_ptr<ClientConnection> client)
{
    // check if alredy has existing replica
    if(replica.lock())
        return false;

    replica = client;

    //std::cout <<"ehehhe " << std::endl;
    return true;
}

ReplicationManager::~ReplicationManager()
{
    if(master_fd_ >=0 )
        close(master_fd_);
}