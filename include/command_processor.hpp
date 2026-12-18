#pragma once

#include "client_connection.hpp"
#include "database_store.hpp"
#include "async/async_request_manager.hpp"
#include "message_types.hpp"
#include "command_types.hpp"
#include "replication_manager.hpp"
#include <string>

class CommandProcessor
{

private:
    Database& db_;
    AsyncRequestManager& async_manager_;
    RedisServer& server_;
    ReplicationManager& replicator_;

    CommandResult executeCommand(const CommandString& cmd,ClientConnection& client);
    CommandResult queueCommand(const CommandString& cmd,ClientConnection& client);

    // String commands
    CommandResult handleSetKey(const std::vector<std::string>& cmd);
    CommandResult handleGetKey(const std::string& keyname);
    CommandResult handleGetType(const std::string& keyname);
    CommandResult handleKeyIncrement(const std::string& keyname);

    // List commands
    CommandResult handleListLength(const std::string& listname);
    CommandResult handleLeftRange(const std::string& listname,int start, int stop);
    CommandResult handleListPop(const std::string& listname,int array_count =1);
    CommandResult handleListPush(bool front,const std::vector<std::string>& cmd);
    CommandResult handleBlockingListPop(const std::string& listname);
    CommandResult handleBLPop(const std::string& listname, ClientConnection& client,const std::string& deadline_raw);

    // Stream commands
    CommandResult handleStreamAdd(const std::vector<std::string>& cmd);
    CommandResult handleStreamRange(const std::vector<std::string>& cmd);
    CommandResult handleStreamReads(const std::vector<std::string>& cmd,std::shared_ptr<ClientConnection> client);
    CommandResult getStreamReadsArray(std::vector<std::string>& key_entries, bool is_blocking );
    //CommandResult handleBlockingStreamReads(const std::vector<std::string>& cmd);

    // Transaction commands
    CommandResult handleStartMulti(ClientConnection& client);
    CommandResult handleMultiExec(ClientConnection& client);
    CommandResult handleDiscard(ClientConnection& client);
    CommandResult handleWatch(const std::vector<std::string>& keys , ClientConnection& client);
    CommandResult handleUnwatch(ClientConnection& client);

    CommandResult handleServerInfo(const std::string& field);
    CommandResult handlePsync(ClientConnection& client);

    bool executeBlockedRequest(std::shared_ptr<PendingRequest>& request);

    bool validateWatchedKeys(ClientConnection& client);

public:

    CommandProcessor(Database& db, AsyncRequestManager& manager,
                     ReplicationManager& replicator, RedisServer& server);

    CommandResult processCommand(const CommandString& cmd,ClientConnection& client);

    void serveBlockedClients();
};
