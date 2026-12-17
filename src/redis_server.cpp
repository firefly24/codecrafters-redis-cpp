#include <cstddef>
#include <cstdint>
#include <iostream>
#include <memory>
#include <netdb.h>
#include <ostream>
#include <stdexcept>
#include <poll.h>
#include <cerrno>
#include <fcntl.h>
#include <string>
#include <sys/fcntl.h>
#include <sys/poll.h>
#include <sys/socket.h>
#include <vector>
#include <cctype>

#include "redis_server.hpp"
#include "async/async_request_manager.hpp"
#include "async/pending_request.hpp"
#include "client_connection.hpp"
#include "database_store.hpp"
#include "message_types.hpp"
#include "resp_encoder.hpp"


bool RedisServer::isReplica()
{
    return is_replica_;
}

RedisServer::RedisServer(uint64_t portno, bool isreplica,std::string master_host, uint64_t master_port): 
                            is_replica_(isreplica),
                            master_host_(master_host),
                            master_port_(master_port),
                            master_fd_(-1),
                            db_(), 
                            async_manager_(),
                            cmd_processor_(db_,async_manager_,*this)
{
    port = (portno == 0)?PORTNO:portno;
    server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd < 0) {
        std::cerr << "Failed to create server socket\n";
        throw std::runtime_error("Failed to create server socket");
    }

    // Since the tester restarts your program quite often, setting SO_REUSEADDR
    // ensures that we don't run into 'Address already in use' errors
    int reuse = 1;
    if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0) {
        close(server_fd);
        std::cerr << "setsockopt failed\n";
        throw std::runtime_error("setsockopt failed");
        
    }

    if(master_host == "localhost")
        master_host_ = "127.0.0.1";

    master_replid_ = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
    master_repl_offset_ = 0;
    
}

bool RedisServer::connectToMaster()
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

    std::string ping_msg = "*1\r\n$4\r\nPING\r\n";
    std::string response;

    // send and validate PING msg first
    if(!sentToMaster(ping_msg))
        return false;

    if(!receiveFromMaster(response))
        return false;

    if( response != "+PONG\r\n")
        return false;

    //std::cout << response << std::endl;

    // send REPL config command 1 now :
    std::vector<std::string> repl_conf_cmd1 = {"REPLCONF", "listening-port",std::to_string(port)};
    //repl_conf_cmd1.push_back(std::to_string(port));

    std::string encoded_msg = RESPEncoder::encodeMsgArray(repl_conf_cmd1);
            
    if(!sentToMaster(encoded_msg))
        return false;
    if(!receiveFromMaster(response) || (response != "+OK\r\n") )
        return false;

    //std::cout << response << std::endl;

    // send REPL config command 2 now :
    std::vector<std::string> repl_conf_cmd2 = {"REPLCONF", "capa", "psync2"};

    encoded_msg = RESPEncoder::encodeMsgArray(repl_conf_cmd2);
            
    if(!sentToMaster(encoded_msg))
        return false;
    if(!receiveFromMaster(response) || (response != "+OK\r\n") )
        return false;

    //std::cout << response << std::endl;

    std::vector<std::string> psync_cmd = {"PSYNC", "?", "-1"};

    encoded_msg = RESPEncoder::encodeMsgArray(psync_cmd);

    if(!sentToMaster(encoded_msg))
        return false;
    if(!receiveFromMaster(response))
        return false;

    //std::cout << response << std::endl;
    //return true;

    return true;
}


bool RedisServer::sentToMaster(const std::string& encoded_msg)
{
    if(master_fd_ < 0)
        return false;

    ssize_t sent = send(master_fd_,encoded_msg.data(),encoded_msg.size(),0);

    return (sent == static_cast<ssize_t>(encoded_msg.size()));
}

bool RedisServer::receiveFromMaster(std::string& response)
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

bool RedisServer::launchServer()
{
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(port);
  
    if (bind(server_fd, (struct sockaddr *) &server_addr, sizeof(server_addr)) != 0) 
    {
        std::cerr << "Failed to bind to port 6379\n";
        return false;
    }

    if( is_replica_ && !connectToMaster() )
    {
        std::cerr << "connect to master failed" << std::endl;
        return false;
    }
  
    int connection_backlog = 5;
    if (listen(server_fd, connection_backlog) != 0) 
    {
        std::cerr << "listen failed\n";
        return false;
    }
    std::cout << "Waiting for a client to connect...\n";

    // You can use print statements as follows for debugging, they'll be visible when running tests.
    std::cout << "Logs from your program will appear here!\n";
    return true;
}


bool RedisServer::connectNonBlockingClient()
{
    socklen_t client_addr_len = sizeof(client_addr);
    int client_fd = accept(server_fd, (struct sockaddr *) &client_addr,&client_addr_len);
    
    if(client_fd < 0)
    {
        std::cerr << "accept failed!" << std::endl;
        return false;
    }

    // make connection non-blocking
    int flags = fcntl(client_fd,F_GETFL,0);
    if( (flags <0) || (fcntl(client_fd,F_SETFL,flags| O_NONBLOCK) < 0) )
    {
        std::cerr << "Failed to set client socket to non-blocking" << std::endl;
        close(client_fd);
        return false;
    }
    
    clients.emplace_back(std::make_shared<ClientConnection>(client_fd, *this));

    std::cout << "Client connected\n";
    return true;
}


int RedisServer::generateValidFds(std::vector<pollfd>& poll_fds)
{
    poll_fds.clear();   
    poll_fds.push_back({server_fd,POLLIN, 0});

    // remove invalid/ closed client connections 
    std::erase_if(clients,[](const std::shared_ptr<ClientConnection>& conn){return !conn->isValid();});
    for (const auto& client_connection: clients)
    {
        short events = (client_connection->isBlocked())?0:POLLIN;
        
        poll_fds.push_back({client_connection->getFd(),events,0});
    }
    return poll_fds.size();
}

void RedisServer::runEventLoop()
{
    if(is_polling)
    {
        std::cerr << "server event loop already running" << std::endl;
        return;
    }

    // right now the server is single threaded, so this should be safe
    // reconsider changing such status variables to atomic/inside lock, when moving to multithreaded design
    is_polling = true; 
    while(true)
    {
        std::vector<pollfd> poll_fds;
        int active_requests = generateValidFds(poll_fds);

        unblockTimedoutClients();

        int timeout = async_manager_.earliestClientTimoutMs();

        int ready_count = poll(poll_fds.data(), poll_fds.size(), timeout);
        if(ready_count < 0)
        {
            // TODO: handle interrupted by a signal case in future
            if ( errno == EINTR )
                continue;

            std::cerr << "Poll failed" << std::endl;
            break;
        }

        if(poll_fds[0].revents & POLLIN)
        {
            if (!connectNonBlockingClient())
                std::cerr << "new client connection failed!" << std::endl;
            // connectNonBlockingClient already pushes the client_fd to clients[],
            // so it can be picked in poll_fds in next iteration
            // so I will not push it to poll_fds here   
        }

        if (poll_fds[0].revents & (POLLERR | POLLHUP | POLLNVAL) )
        {
            std::cerr << "Listening socket reported error!" << std::endl;
            break;
        }

        for(std::size_t i=1; i<poll_fds.size(); i++)
        {
            if( (!clients[i-1]->isBlocked()) && (poll_fds[i].revents & POLLIN) )
            {
                if(!clients[i-1]->serveRequest())
                {
                    clients[i-1]->closeConnection();
                }
                else
                { 
                    if (async_manager_.hasUnblockableClients())
                        cmd_processor_.serveBlockedClients();
                }
            }
            if (poll_fds[i].revents & (POLLERR | POLLHUP | POLLNVAL) ) 
                clients[i-1]->closeConnection();
        }
    }
}

CommandResult RedisServer::processCommand( const std::vector<std::string>& cmd,ClientConnection& client)
{
    return cmd_processor_.processCommand(cmd, client);
}

void RedisServer::unblockTimedoutClients()
{
    auto requests = async_manager_.expireOverdueRequests();

    for(auto& request : requests)
    {
        if(auto client = request->client.lock())
            client->handleResponse(NULL_RESPONSE);
    }
}

 std::string RedisServer::getReplicationInfo()
 {
    std::string response;

    if(isReplica())
        response = "role:slave";
    else
        response = "role:master";

    response += "\r\n";// + "master_replid:" ;
    response += "master_replid:" + master_replid_ + "\r\n";
    response += "master_repl_offset:" + std::to_string(master_repl_offset_);

    return response;
 }


std::string RedisServer::getMasterReplId()
{
    return master_replid_;
}

RedisServer::~RedisServer()
{
    if(server_fd >= 0)
        close(server_fd);

    if(master_fd_ >= 0)
        close(master_fd_);
}