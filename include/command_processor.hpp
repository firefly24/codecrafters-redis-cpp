#pragma once

#include "database_store.hpp"
#include "async/async_request_manager.hpp"
#include "message_types.hpp"

class CommandProcessor
{

private:
    Database& db_;
    AsyncRequestManager& async_manager_;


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
    CommandResult handleWatch(const std::string& keyname /*, ClientConnection& client*/);

    CommandResult getStreamReadsArray(std::vector<std::string>& key_entries, bool is_blocking );

    bool executeBlockedRequest(std::shared_ptr<PendingRequest>& request);

public:

    CommandProcessor(Database& db, AsyncRequestManager& manager);

    CommandResult processCommand(const std::vector<std::string>& cmd,ClientConnection& client);
    CommandResult executeCommand(const std::vector<std::string>& cmd,ClientConnection& client);
    CommandResult queueCommand(const std::vector<std::string>& cmd,ClientConnection& client);

    void serveBlockedClients();
};
