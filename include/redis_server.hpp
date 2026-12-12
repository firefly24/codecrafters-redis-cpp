#pragma once

#include <optional>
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
    std::vector<std::shared_ptr<ClientConnection>> clients;
    Database db_;
    AsyncRequestManager async_manager_;
    CommandProcessor cmd_handler_;


    int generateValidFds(std::vector<pollfd>& poll_fds);
    bool connectNonBlockingClient();

    /*
    CommandResult handleSetKey(const std::vector<std::string>& cmd);
    CommandResult handleGetKey(const std::string& keyname);
    CommandResult handleGetType(const std::string& keyname);
    CommandResult handleKeyIncrement(const std::string& keyname);

    CommandResult handleListLength(const std::string& listname);
    CommandResult handleLeftRange(const std::string& listname,int start, int stop);
    CommandResult handleListPop(const std::string& listname, bool is_blocking, int array_count =0);
    CommandResult handleListPush(bool front,const std::vector<std::string>& cmd);

    CommandResult handleStreamAdd(const std::vector<std::string>& cmd);
    CommandResult handleStreamRange(const std::vector<std::string>& cmd);
    CommandResult handleStreamReads(const std::vector<std::string>& cmd,std::shared_ptr<ClientConnection> client);

    CommandResult handleStartMulti(ClientConnection& client);
    CommandResult handleMultiExec(ClientConnection& client);
    CommandResult handleDiscard(ClientConnection& client);
    CommandResult handleWatch(const std::string& keyname);

    CommandResult getStreamReadsArray(std::vector<std::string>& key_entries, bool is_blocking );
    static std::optional<Deadline> parseDeadline(const std::string& deadline);
    static std::optional<Deadline> parseDeadlineMs(const std::string& deadline);
    */

    //void serveBlockedClients();
    //bool executeBlockedRequest(std::shared_ptr<PendingRequest>& request);

    void unblockTimedoutClients();
public:

    explicit RedisServer();

    bool launchServer();

    void runEventLoop();

    CommandResult processCommand(const std::vector<std::string>& cmd,ClientConnection& client);
    CommandResult executeCommand(const std::vector<std::string>& cmd,ClientConnection& client);
    CommandResult queueCommand(const std::vector<std::string>& cmd,ClientConnection& client);

    ~RedisServer();

    // Delete copy 
    RedisServer& operator=(const RedisServer&) = delete;
    RedisServer(const RedisServer&) = delete;
};