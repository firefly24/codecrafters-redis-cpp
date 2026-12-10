#include <algorithm>
#include <cerrno>
#include <chrono>
#include <memory>
#include <stdexcept>
#include <unistd.h>
#include <sys/socket.h>
#include <iostream>
#include <stdexcept>
#include "client_connection.hpp"

//#include "async/async_request_manager.hpp"
#include "async/pending_request.hpp"
#include "message_types.hpp"
#include "redis_server.hpp"
#include "resp_encoder.hpp"
#include "resp_parser.hpp"

ClientConnection::ClientConnection(int fd, RedisServer& server): client_fd(fd), 
                                                                 server_(server),
                                                                 is_blocked(false)
{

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

        CommandResult response = server_.processCommand(cmd);

        if(!handleResponse(response))
            return false;
    }
    return true;
}

bool ClientConnection::handleResponse(const CommandResult& response)
{
    if(response.type == MsgType::DEFER)
    {
        //deferResponse(response);
        return true;
    }
    std::string reply = encodeResponse(response);
    return sendResponse(reply);
}

std::string ClientConnection::encodeResponse(const CommandResult& response)
{
    if(response.type == MsgType::ARRAY)
    {
        return RESPEncoder::encodeMsgArray(response.result_array);
    }
    if(response.type == MsgType::RAW)
    {
        return response.result;
    }
    else 
    {
        return RESPEncoder::encodeMsg(response.result, response.type);
    }
}

bool ClientConnection::sendResponse(const std::string& response)
{
    ssize_t sent = send(client_fd,response.data(), response.size(), 0);
    if(sent < 0)
    {
        std::cerr << "Send failed" << std::endl;
        //return false;
        // right now we don't know what to do for send failures, retry or close connection
    }
    return true;
}

void ClientConnection::closeConnection()
{
    unblock(pending_request_);
    if(client_fd>=0)
        close(client_fd);
    client_fd = -1;
    pending_request_ = nullptr;
}

bool ClientConnection::isValid() const
{
    return (client_fd != -1);
}

bool ClientConnection::isBlocked() const
{
    return is_blocked;
}

void ClientConnection::block(std::shared_ptr<PendingRequest> request)
{
    setPendingRequest(request);
    is_blocked = true;
}

void ClientConnection::unblock(const std::shared_ptr<PendingRequest>& request)
{
    if(pending_request_ != request)
        return;

    removePendingRequest();
    is_blocked = false;
}

void ClientConnection::setPendingRequest(std::shared_ptr<PendingRequest> request)
{
    if(pending_request_)
        throw std::logic_error("Client aleady has a pending request!");

    pending_request_ =request;
}

bool ClientConnection::hasPendingRequest()
{
    return (pending_request_ != nullptr);
}

/*
bool ClientConnection::deadlineExpired()
{
    if(!pending_request_ || (!pending_request_->deadline.has_value()) ) 
        return false;

    if (pending_request_->deadline <= std::chrono::steady_clock::now())
    {
        pending_request_->state_ = RequestState::TimedOut;
        return true;
    }   
    return false;
}

void ClientConnection::expireBlockingRequest()
{
    if(!pending_request_)
        return;

    if(pending_request_->deadline.has_value() && pending_request_->state_ == RequestState::TimedOut)
        removePendingRequest();
}
*/


void ClientConnection::removePendingRequest()
{
    pending_request_ = nullptr;
}

ClientConnection::~ClientConnection()
{
    closeConnection();
}
