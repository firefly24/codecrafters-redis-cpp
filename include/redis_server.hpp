#pragma once

#include <stdio.h>
#include <chrono>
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
#include <unordered_map>
#include <queue>
//#include <asio.hpp>

#include "client_connection.hpp"
#include "message_types.hpp"
#include "database_store.hpp"
#include "client_manager.hpp"

#define PORTNO 6379

/*
enum class ExpiryTimeUnit
{
    MILLISECONDS,
    SECONDS
};
*/

enum class KeyType;

using BlockedClientRef = std::weak_ptr<ClientConnection>;

class RedisServer
{
private:

    int server_fd{-1};
    int port{PORTNO};
    bool is_polling{false};
    struct sockaddr_in server_addr{};
    struct sockaddr_in client_addr{};
    //std::vector<std::unique_ptr<ClientConnection>> clients;
    std::vector<std::shared_ptr<ClientConnection>> clients;
    //SharedStore global_store;
    Database db_;
    ClientManager manager_;

    CommandResult handleSetKey(const std::vector<std::string>& cmd);
    CommandResult handleGetKey(const std::string& keyname);
    CommandResult handleGetType(const std::string& keyname);
    CommandResult handleListLength(const std::string& listname);
    CommandResult handleLeftRange(const std::string& listname,int start, int stop);
    CommandResult handleListPop(const std::string& listname, bool is_blocking, int array_count =0);
    CommandResult handleListPush(bool front,const std::vector<std::string>& cmd);

    CommandResult handleStreamAdd(const std::vector<std::string>& cmd);

public:

    explicit RedisServer();

    bool launchServer();

    bool connectNonBlockingClient();

    int generateValidFds(std::vector<pollfd>& poll_fds);

    void runEventLoop();

    CommandResult processCommand( const std::vector<std::string>& cmd);

    std::vector<std::string> processCommandComplex(const std::vector<std::string>& cmd);

    void requestWaiterRegistration(const std::string& listname,BlockedClientRef client);

    std::shared_ptr<ClientConnection> getNextWaitingClient(const std::string& listname);

    void wakeBlockedClient(std::string& listname);

    ~RedisServer();

    // Delete copy 
    RedisServer& operator=(const RedisServer&) = delete;
    RedisServer(const RedisServer&) = delete;
};