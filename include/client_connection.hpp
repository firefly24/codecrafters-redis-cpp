#pragma once

#include <cstddef>
#include <cstring>
#include <cstdint>
#include <queue>
#include <string>
#include <memory>
#include <unordered_map>
#include <vector>
#include <optional>

#include "message_types.hpp"

using CommandString = std::vector<std::string>;

class RedisServer;

class PendingRequest;

class ClientConnection : public std::enable_shared_from_this<ClientConnection>
{

private:
    int client_fd;
    RedisServer &server_;

    // transaction handling state
    std::shared_ptr<PendingRequest> pending_request_;
    std::optional<std::queue<CommandString>> queued_cmds_;
    std::unordered_map<std::string, uint64_t> watched_keys_;

    // send/receive bookkeeping
    std::string pending_output_;
    std::size_t bytes_sent_{0};

    bool sendResponse(const std::string& response);

public: 
    
    explicit ClientConnection(int fd, RedisServer& server);

    bool serveRequest();
    bool handleResponse(const CommandResult& response);
    bool hasPendingOutput() const;
    void closeConnection();

    bool resumeSendResponse();

    bool isValid() const;
    int getFd() const;

    // For blocking commands management
     bool isBlocked() const;
    void block(std::shared_ptr<PendingRequest> request);
    void unblock(const std::shared_ptr<PendingRequest>& request);
    std::shared_ptr<ClientConnection> getClientSharedRef();
 
    // Transaction Mode management
    void createTransaction();
    bool queueCommand(const CommandString& cmd);
    std::queue<CommandString> getTransactionQueue();
    bool discardTransaction();
    bool isTransactionMode() const;

    void addWatchKey(const std::string& key_name,const uint64_t& version);
    void clearWatchedKeys();
    std::unordered_map<std::string, uint64_t>& getWatchedKeys();

    ~ClientConnection();

    // disable copy
    ClientConnection& operator=(const ClientConnection&) = delete;
    ClientConnection(const ClientConnection&) = delete;

    // disable move
    ClientConnection& operator=(ClientConnection&&) = delete;
    ClientConnection(ClientConnection&&) = delete;

};