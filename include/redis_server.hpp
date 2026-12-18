#pragma once

#include <cstdint>
#include <stdio.h>
#include <cstdlib>
#include <netinet/in.h>
#include <cstring>
#include <sys/poll.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <vector>
#include <memory>
//#include <asio.hpp>

#include "async/pending_request.hpp"
#include "client_connection.hpp"
#include "message_types.hpp"
#include "database_store.hpp"
#include "async/async_request_manager.hpp"
#include "command_processor.hpp"
#include "replication_manager.hpp"

#define PORTNO 6379

enum class KeyType;

class RedisServer
{
private:

    int server_fd{-1};
    int port{PORTNO};
    bool is_polling{false};
    struct sockaddr_in server_addr{};
    struct sockaddr_in client_addr{};
    std::vector<std::shared_ptr<ClientConnection>> connections;
    Database db_;
    AsyncRequestManager async_manager_;
    ReplicationManager replicator_;
    CommandProcessor cmd_processor_;

    //std::shared_ptr<ClientConnection> replica_server;

    // replica related
    //bool is_replica_;
    //std::string master_replid_;
    //uint64_t master_repl_offset_;

    // master-slave related
    //std::string master_host_;
    //uint64_t master_port_;
    //int master_fd_;

    int generateValidFds(std::vector<pollfd>& poll_fds);
    bool connectNonBlockingClient();

    void unblockTimedoutClients();
    
public:

    explicit RedisServer(uint64_t portno, bool replica, std::string master_host, uint64_t master_port);

    bool launchServer();

    void runEventLoop();

    std::shared_ptr<ClientConnection> registerConnection(int fd, bool is_blocking,ConnectionType type= ConnectionType::CLIENT);

    CommandResult processCommand(const std::vector<std::string>& cmd,ClientConnection& client);

    ~RedisServer();

    // Delete copy 
    RedisServer& operator=(const RedisServer&) = delete;
    RedisServer(const RedisServer&) = delete;
};