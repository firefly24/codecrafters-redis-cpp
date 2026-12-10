#pragma once

#include <optional>
#include <string>
#include <memory>
#include <chrono>
#include <optional>

#include "message_types.hpp"

class RedisServer;

class PendingRequest;

class ClientConnection : public std::enable_shared_from_this<ClientConnection>
{

private:
    int client_fd;
    RedisServer &server_;
    bool is_blocked;
    std::shared_ptr<PendingRequest> pending_request_;

    void setPendingRequest(std::shared_ptr<PendingRequest> request);
    bool hasPendingRequest();
    void removePendingRequest();
public: 
    
    explicit ClientConnection(int fd, RedisServer& server);

    bool serveRequest();
    bool handleResponse(const CommandResult& response);

    std::string encodeResponse(const CommandResult&);
    bool sendResponse(const std::string& response);

    void closeConnection();

    bool isValid() const;

    bool isBlocked() const;

    int getFd() const;

    void block(std::shared_ptr<PendingRequest> request);
    void unblock(const std::shared_ptr<PendingRequest>& request);

    //bool deadlineExpired();

    //void expireBlockingRequest();

    ~ClientConnection();

    // disable copy
    ClientConnection& operator=(const ClientConnection&) = delete;
    ClientConnection(const ClientConnection&) = delete;

    // disable move
    ClientConnection& operator=(ClientConnection&&) = delete;
    ClientConnection(ClientConnection&&) = delete;

};