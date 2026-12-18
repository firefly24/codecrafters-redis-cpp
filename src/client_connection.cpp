#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <unistd.h>
#include <sys/socket.h>
#include <iostream>
#include <stdexcept>
#include <vector>

#include "client_connection.hpp"
#include "async/pending_request.hpp"
#include "message_types.hpp"
#include "resp_encoder.hpp"
#include "resp_parser.hpp"
#include "redis_server.hpp"

ClientConnection::ClientConnection( int fd, 
                                    RedisServer& server,
                                    ConnectionType type)
    :   client_fd(fd), 
        server_(server),
        conn_type_(type)
{

}

bool ClientConnection::setAsReplica()
{
    if(conn_type_ != ConnectionType::CLIENT)
        return false;

    conn_type_ = ConnectionType::REPLICA_SERVER;
    return true;
}

bool ClientConnection::setAsMaster()
{
    conn_type_ = ConnectionType::MASTER_SERVER;
    return true;
}

int ClientConnection::getFd() const
{
    return client_fd;
}

/* Returns false only when client is no longer servicable, 
    like when client closes connection
    return true otherwise
*/
bool ClientConnection::serveRequest()
{
    if(client_fd < 0)
        return false;

    char buffer[1024];
    ssize_t received = recv(client_fd,buffer,sizeof(buffer),0);

    if( received ==0 )
        return false;

    if(received < 0 )
    {
        if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)
            return true;

        std::cerr << "Receive failed!" << std::endl;
        return false;
    }
    else 
    {
        // TODO: incomplete send/receive not supported yet
        std::vector<std::string> cmd = RESPParser::parse(std::string{buffer,(std::size_t)received});

        CommandResult response = server_.processCommand(cmd,*this);

        if(conn_type_ == ConnectionType::MASTER_SERVER)
        {
        //    std::cout << cmd[0] << std::endl;
            return true;
        }
        //    response.type = MsgType::NO_RESPONSE;

        if(!handleResponse(response))
            return false;
    }
    return true;
}

bool ClientConnection::handleResponse(const CommandResult& response)
{
    if(response.isDeferred() || response.needNoResponse())
        return true;
    
    std::string reply = RESPEncoder::encodeResponse(response);
    return sendResponse(reply);
}

bool ClientConnection::hasPendingOutput() const
{
    return (bytes_sent_ < pending_output_.size());
}

bool ClientConnection::resumeSendResponse()
{
    while(bytes_sent_ < pending_output_.size())
    {
        ssize_t sent = send(client_fd,
                            pending_output_.data() + bytes_sent_, 
                            pending_output_.size() - bytes_sent_, 0);

        if(sent > 0)
        {
            bytes_sent_ += static_cast<std::size_t>(sent);
            continue;
        }

        if(sent == 0)
            return false;

        if(sent < 0)
        {
            if (errno == EINTR) 
                continue;
            if( (errno == EAGAIN) || (errno == EWOULDBLOCK) )
                return true;

            std::cerr << "Send failed: " <<strerror(errno) << std::endl;
            return false;
        }
    }

    pending_output_.clear();
    bytes_sent_ = 0;

    return true;
}

bool ClientConnection::sendResponse(const std::string& response)
{
    pending_output_ = std::move(response);
    bytes_sent_ = 0;
    
    return resumeSendResponse();
}


bool ClientConnection::isValid() const
{
    return (client_fd != -1);
}

bool ClientConnection::isBlocked() const
{
    return (pending_request_ != nullptr);
}

std::shared_ptr<ClientConnection> ClientConnection::getClientSharedRef()
{
    return shared_from_this();
}

void ClientConnection::block(std::shared_ptr<PendingRequest> request)
{
    if(pending_request_)
        throw std::logic_error("Client aleady has a pending request!");

    pending_request_ =request;
}

void ClientConnection::unblock(const std::shared_ptr<PendingRequest>& request)
{
    if(pending_request_ != request)
        return;

    pending_request_ = nullptr;
}

// Transaction Mode management
void ClientConnection::createTransaction()
{
    // TODO: for now assume it is not already in multi mode
    queued_cmds_.emplace();
}

bool ClientConnection::queueCommand(const CommandString& cmd)
{
    if(!isTransactionMode())
        return false;

    queued_cmds_->push(cmd);
    return true;
}

std::queue<CommandString> ClientConnection::getTransactionQueue()
{
    if(!isTransactionMode())
        return {};

    auto commands = std::move(*queued_cmds_);
    queued_cmds_.reset();
    clearWatchedKeys();

    return commands;
}

bool ClientConnection::discardTransaction()
{
    if(!isTransactionMode())
        return false;

    queued_cmds_.reset();
    clearWatchedKeys();
    return true;
}

bool ClientConnection::isTransactionMode() const
{
    return queued_cmds_.has_value();
}


void ClientConnection::addWatchKey(const std::string& key_name, const uint64_t& version)
{
    if(key_name.empty())
        return;

    watched_keys_[key_name] = version;

}

void ClientConnection::clearWatchedKeys()
{
    watched_keys_.clear();
}

std::unordered_map<std::string, uint64_t>& ClientConnection::getWatchedKeys()
{
    return watched_keys_;
}

bool ClientConnection::isReplica() const
{
    return (conn_type_ == ConnectionType::REPLICA_SERVER);
}

bool ClientConnection::isMaster() const 
{
    return (conn_type_ == ConnectionType::MASTER_SERVER);
}

bool ClientConnection::isRegularClient() const
{
    return (conn_type_ == ConnectionType::CLIENT);
}

ConnectionType ClientConnection::getConnectionType() const
{
    return conn_type_;
}

void ClientConnection::closeConnection()
{
    unblock(pending_request_);
    if(client_fd>=0)
        close(client_fd);
    client_fd = -1;
    pending_request_ = nullptr;
}

ClientConnection::~ClientConnection()
{
    closeConnection();
}
