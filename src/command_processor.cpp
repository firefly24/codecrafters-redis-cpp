#include "command_types.hpp"
#include "async/async_request_manager.hpp"
#include "message_types.hpp"
#include "replication_manager.hpp"
#include "resp_encoder.hpp"
#include "client_connection.hpp"
#include <sys/types.h>
#include "command_processor.hpp"
#include "redis_server.hpp"

#include <string>
#include <vector>
#include <iostream>


static const std::unordered_map<DatabaseError,std::string> db_err_msg_ =
{
    {DatabaseError::NONE, ""},
    {DatabaseError::INVALID_ARGS, ""},
    {DatabaseError::INVALID_KEY, ""},
    {DatabaseError::STREAM_ENTRY_ID_ZERO, "ERR The ID specified in XADD must be greater than 0-0"},
    {DatabaseError::STREAM_ENTRY_ID_LESSER, "ERR The ID specified in XADD is equal or smaller than the target stream top item"},
    {DatabaseError::INVALID_INTEGER, "ERR value is not an integer or out of range"}
};


CommandProcessor::CommandProcessor( Database& db, 
                                    AsyncRequestManager& manager,
                                    ReplicationManager& replicator,
                                    RedisServer& server)
: db_(db), async_manager_(manager), replicator_(replicator), server_(server)
{

}


void CommandProcessor::serveBlockedClients()
{
    std::size_t idx = 0;

    KeyType key_type = async_manager_.getBlockingKeyType();

    if(key_type == KeyType::LIST)
    {
        while( auto request = async_manager_.getNextRequest(idx))
        {
            if(!executeBlockedRequest(request))
            {
                async_manager_.clearResourceNotification();
                return ;
            }
        }
    }
    if(key_type == KeyType::STREAM)
    {
        while( auto request = async_manager_.getNextRequest(idx))
            executeBlockedRequest(request);
    }
}

bool CommandProcessor::executeBlockedRequest(std::shared_ptr<PendingRequest>& request)
{
    auto client = request->client.lock();
    if(!client)
    {
        async_manager_.cancelRequest(request);
        return true;
    }

    CommandResult response;

    if( request->cmd == "BLPOP")
    {
        response = handleBlockingListPop(request->key);
    }
    else if (request->cmd == "XREAD") 
    {
        response = getStreamReadsArray(request->cmd_args,true);
    }
    else {
        return false;
    }

    if(response.isDeferred())
        return false;
    
    async_manager_.completeRequest(request);
    client->handleResponse(response);
    return true;

}


CommandResult CommandProcessor::queueCommand(const std::vector<std::string>& cmd,ClientConnection& client)
{
    CommandResult response;

    if(client.isTransactionMode())
    {
        client.queueCommand(cmd);
        return simpleResponseMsg("QUEUED");
    }
    return response;
}

CommandResult CommandProcessor::processCommand( const CommandString& cmd,ClientConnection& client)
{
    if(cmd.empty())
    {
        return emptyResponse();
    }

    Command command = toCommand(cmd[0]);

    if(client.isTransactionMode() && !isControlCommandType(command) )
        return queueCommand(cmd, client);

    CommandResult result = executeCommand(cmd,client);

    // forward command to replica if it modifies data
    if(replicator_.hasReplica() && (isDataWriteCommandType(command)))
    {
        if(!replicator_.sendToReplica(cmd))
            std::cerr << "Sync to replica failed" << std::endl;
    }

    return result;
}

CommandResult CommandProcessor::executeCommand(const CommandString & cmd,ClientConnection& client)
{
    Command command = toCommand(cmd[0]);
    CommandResult response;

    switch (command) 
    {
        case Command::PING:
        {
            return simpleResponseMsg("PONG");
        }
        case Command::ECHO:
        {
            if(cmd.size() == 2)
                return bulkResponse(cmd[1]);

            break;
        }
        case Command::GET:
        {
            if(cmd.size() == 2)
                return handleGetKey(cmd[1]);
            break;
        }
        case Command::SET:
        {
            return handleSetKey(cmd);
        }
        case Command::RPUSH:
        {
            return handleListPush(false,cmd);
        }
        case Command::LPUSH:
        {
            return handleListPush(true,cmd);
        }
        case Command::LRANGE:
        {
            if(cmd.size() == 4 )
            {
                // TODO: can throw exception, replace with robust mechanism later
                int start = std::stoi(cmd[2]);
                int stop = std::stoi(cmd[3]);

                return handleLeftRange(cmd[1],start,stop);
            }
            break;
        }
        case Command::LLEN:
        {
            if (cmd.size() == 2)
                return handleListLength(cmd[1]);
            break;
        }
        case Command::LPOP:
        { 
            response.type = MsgType::EMPTY;

            if(cmd.size() == 2)
                return handleListPop(cmd[1],1);
            if(cmd.size() == 3)
            {
                int expected_multi_count = std::stoi(cmd[2]);
                return handleListPop(cmd[1],expected_multi_count);
            }
            break;
        }
        case Command::BLPOP:
        {            
            if(cmd.size() == 3)
                return handleBLPop(cmd[1],client,cmd[2]);

            break;
        }
        case Command::TYPE:
        {
            if(cmd.size() == 2)
                return handleGetType(cmd[1]);

            break;
        }
        case Command::XADD:
        {
            if(cmd.size() >= 3)
                return handleStreamAdd(cmd);
            
            break;
        }
        case Command::XRANGE:
        {
            if(cmd.size() == 4)
                return handleStreamRange(cmd);

            break;
        }
        case Command::XREAD:
        {
            if(cmd.size() >= 4)
                return handleStreamReads(cmd,client.shared_from_this());

            break;
        }
        case Command::INCR:
        {
            if(cmd.size() == 2)
                return handleKeyIncrement(cmd[1]);

            break;
        }
        case Command::MULTI:
        {
            return handleStartMulti(client);
        }
        case Command::EXEC:
        {
            return handleMultiExec(client);
        }
        case Command::DISCARD:
        {
            return handleDiscard(client);
        }
        case Command::WATCH:
        {
            if(cmd.size() >= 2)
            {
                std::vector<std::string> keys(cmd.begin()+1,cmd.end());

                return handleWatch(keys,client);
            }
            break;
        }
        case Command::UNWATCH:
        {
            return handleUnwatch(client);
        }
        case Command::INFO:
        {
            if(cmd.size() > 1)
                return handleServerInfo(cmd[1]);

            break;
        }
        case Command::REPLCONF:
        {
            return simpleResponseMsg("OK");
        }
        case Command::PSYNC:
        {
            if(cmd.size() == 3)
            {
                if( (cmd[1] == "?") && (cmd[2] == "-1") )
                {
                    return handlePsync(client);
                }
            }
            break;
        }
        default:
        {
            return invalidResponseMsg();
        }
    }
    //std::cout << cmd[0] << std::endl;
    return invalidResponseMsg();
}

CommandResult CommandProcessor::handleGetType(const std::string& keyname)
{
    return simpleResponseMsg(db_.getKeyType(keyname));
}

CommandResult CommandProcessor::handleGetKey(const std::string& keyname)
{
    std::string result;

    if(db_.getValue(keyname, result))
        return bulkResponse(result);

    return emptyResponse();
}

CommandResult CommandProcessor::handleSetKey(const std::vector<std::string>& cmd)
{
    if(cmd.size() >=3)
    {
        if(cmd.size() == 3)
        {
            db_.setValue(cmd[1],cmd[2]); 
        }
        else if(cmd.size() == 5)
        {
            int duration  = std::stoi(cmd[4]);

            if(cmd[3] == "EX")
                db_.setValue(cmd[1],cmd[2],duration,ExpiryTimeUnit::SECONDS);
            else if(cmd[3] == "PX")
                db_.setValue(cmd[1], cmd[2], duration,ExpiryTimeUnit::MILLISECONDS);
            else
                return invalidResponseMsg();
        }
        return simpleResponseMsg("OK");
    }
    return invalidResponseMsg();
}

CommandResult CommandProcessor::handleKeyIncrement(const std::string& keyname)
{
    std::string result;
    DatabaseError error_code = db_.incrementValue(keyname, result);

    if(error_code == DatabaseError::NONE)
        return integerTypeResponseMsg(result);
    
    return errorResponseMsg(db_err_msg_.at(error_code));
}

CommandResult CommandProcessor::handleListLength(const std::string& listname)
{
    std::size_t list_size = db_.getListSize(listname);

    return integerTypeResponseMsg(std::to_string(list_size));
}

CommandResult CommandProcessor::handleListPush(bool front,const std::vector<std::string>& cmd)
{
    int list_size = -1;
    int items_size = 0;
    if ( (cmd.size() >= 3) )
    {
        std::vector<std::string> items(cmd.begin()+2,cmd.end());

        if(front)
            list_size = db_.pushFront(cmd[1], items);
        else
            list_size = db_.pushBack(cmd[1], items);

        if(list_size != -1)
        {
            async_manager_.notifyResourceAvailable(cmd[1],KeyType::LIST);
            return integerTypeResponseMsg(std::to_string(list_size));
        }
    }
    return invalidResponseMsg();
}

CommandResult CommandProcessor::handleListPop(const std::string& listname,int array_count)
{
    CommandResult response;

    response.result_array =  db_.popFront(listname,array_count);

    if(!response.result_array.size())
        return emptyResponse();
    
    if(array_count == 1)
        return bulkResponse(response.result_array[0]);

    response.type = MsgType::ARRAY;
    return response;
}

CommandResult CommandProcessor::handleBLPop(const std::string& listname, ClientConnection& client,const std::string& deadline_raw)
{
    CommandResult response = handleBlockingListPop(listname);

    if(response.isDeferred())
    {
        std::optional<Deadline> deadline = AsyncRequestManager::parseDeadline(deadline_raw);
        async_manager_.registerNewRequest(client.getClientSharedRef(),listname,"BLPOP", {}, deadline);
    }
    return response;
}

CommandResult CommandProcessor::handleBlockingListPop(const std::string& listname)
{
    CommandResult response;
    response.result_array =  db_.popFront(listname,1);

    if(!response.result_array.size())
        return deferResponse();
    
    response.result_array.insert(response.result_array.begin(),listname);
    response.type = MsgType::ARRAY;
    return response;
}

CommandResult CommandProcessor::handleLeftRange(const std::string& listname,int start, int stop)
{
    CommandResult response;
    response.result_array = db_.getListRange(listname,start,stop);
    response.type = MsgType::ARRAY;

    return response;
}

CommandResult CommandProcessor::handleStreamAdd(const std::vector<std::string>& cmd)
{
    CommandResult response;

    if(cmd.size() >=3)
    {
        std::string stream_name = cmd[1];
        std::string entry_id = cmd[2];

        std::vector<std::string> kv_pairs(cmd.begin()+3,cmd.end());

        const DatabaseError ret = db_.addStreamEntry(stream_name,entry_id,kv_pairs);
        if(ret == DatabaseError::NONE)
        {
            async_manager_.notifyResourceAvailable(stream_name, KeyType::STREAM);
            return bulkResponse(entry_id);
        }
        else 
        {
            return errorResponseMsg(db_err_msg_.at(ret));
        }
    }
    return response;
}

CommandResult CommandProcessor::handleStreamRange(const std::vector<std::string>& cmd)
{
    if(cmd.size() != 4)
        return invalidResponseMsg();

    const std::string& stream_name = cmd[1];
    const std::string& start_id = cmd[2];
    const std::string& end_id = cmd[3];

    std::vector<StreamEntry> entries = db_.getStreamRange(stream_name, start_id, end_id);

    return rawResponseMsg(RESPEncoder::encodeStream(entries));
}

CommandResult CommandProcessor::handleStreamReads(const std::vector<std::string>& cmd,std::shared_ptr<ClientConnection> client)
{
    CommandResult response;

    if( (cmd.size() < 4) || (cmd.size()%2) )
        return response;

    std::string arg1 = cmd[1];

    std::transform(arg1.begin(), arg1.end(), arg1.begin(),
                   [](unsigned char ch){return std::toupper(ch);} );
    
    int start_idx = 0;
    int num_streams = 0;
    int blocking_duration = 0;
    bool is_blocking = false;
    if( (arg1 == "STREAMS") )
    {
        start_idx = 2;
    }
    else if (arg1 == "BLOCK") 
    {    
        std::string arg2 = cmd[3];
        std::transform(arg2.begin(), arg2.end(), arg2.begin(),
                   [](unsigned char ch){return std::toupper(ch);} );

        if(arg2 != "STREAMS")
            return response;

        is_blocking = true;
        blocking_duration = std::stoi(cmd[2]);
        start_idx = 4;
    }
    else {
        return response;
    }

    std::vector<std::string> kv_pairs(cmd.begin()+start_idx, cmd.end());

    response =  getStreamReadsArray(kv_pairs,is_blocking);

    if(response.isDeferred())
    {
        async_manager_.registerNewRequest(client,kv_pairs[0], cmd[0], kv_pairs, AsyncRequestManager::parseDeadlineMs(cmd[2]));
    }
    return response;
}

CommandResult CommandProcessor::handleStartMulti(ClientConnection& client)
{
    if(!client.isTransactionMode())
    {
        client.createTransaction();
        return simpleResponseMsg("OK");
    }
    return invalidResponseMsg();
}

CommandResult CommandProcessor::handleMultiExec(ClientConnection& client)
{    
    if(client.isTransactionMode())
    {
        if(!validateWatchedKeys(client))
        {
            client.discardTransaction();
            return nullResponse();
        }

        std::vector<std::string> encoded_responses;
        std::queue<CommandString> commands = client.getTransactionQueue();

        encoded_responses.reserve(commands.size());
        while(!commands.empty())
        {
            CommandResult cmd_response = executeCommand(commands.front(),client);
            
            if( !cmd_response.isDeferred() )
                encoded_responses.push_back(RESPEncoder::encodeResponse(cmd_response));

            commands.pop();
        }
        return rawResponseMsg(RESPEncoder::encodeRawArray(encoded_responses));
    }
    else 
        return errorResponseMsg("ERR EXEC without MULTI");
}

CommandResult CommandProcessor::handleDiscard(ClientConnection& client)
{
    if(client.discardTransaction())
        return simpleResponseMsg("OK");
    else 
        return errorResponseMsg("ERR DISCARD without MULTI");
}

CommandResult CommandProcessor::handleWatch(const std::vector<std::string>& keys, ClientConnection& client)
{
    if(client.isTransactionMode())
        return errorResponseMsg("ERR WATCH inside MULTI is not allowed");

    for(auto& key: keys)
    {
        client.addWatchKey(key, db_.getKeyVersion(key));
    }
    
    return simpleResponseMsg("OK");
}

CommandResult CommandProcessor::handleUnwatch(ClientConnection& client)
{
    client.clearWatchedKeys();
    return simpleResponseMsg("OK");
}

CommandResult CommandProcessor::getStreamReadsArray(std::vector<std::string>& key_entries ,bool is_blocking )
{
    CommandResult response;
    std::size_t num_streams = key_entries.size()/2;

    std::vector<std::string> stream_results;
    stream_results.reserve(num_streams);

    for(int idx = 0;idx < num_streams; idx++)
    {
        const std::string& stream_name = key_entries[idx];
        std::string& start_id = key_entries[idx + num_streams];

        std::vector<StreamEntry> entries = db_.getStreamEntriesFrom(stream_name, start_id);

        if(entries.empty() && is_blocking)
            return deferResponse();

        std::string result = "*2\r\n" 
                            + RESPEncoder::encodeMsg(stream_name,MsgType::BULK) 
                            + RESPEncoder::encodeStream(entries);

        stream_results.push_back(std::move(result));
    }
    return rawResponseMsg(RESPEncoder::encodeRawArray(stream_results));
}

bool CommandProcessor::validateWatchedKeys(ClientConnection& client)
{
    auto& watched_keys = client.getWatchedKeys();

    for(auto& [key,version]: watched_keys)
    {
        if(db_.getKeyVersion(key) != version)
            return false;
    }
    return true;
}

 CommandResult CommandProcessor::handleServerInfo(const std::string& field)
 {
    if(field == "replication")
    {
        return bulkResponse(replicator_.getReplicationInfo());
    }
    return invalidResponseMsg();
 }

 CommandResult CommandProcessor::handlePsync(ClientConnection& client)
 {
    if(!replicator_.sendFullResync(client))
        return errorResponseMsg("ERR Replication synchronization failed");

    //client.setAsReplica();
    return noResponse();
 }