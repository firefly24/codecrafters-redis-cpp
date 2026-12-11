#include <cstddef>
#include <iostream>
#include <memory>
#include <optional>
#include <queue>
#include <stdexcept>
#include <poll.h>
#include <cerrno>
#include <fcntl.h>
#include <string>
#include <sys/fcntl.h>
#include <sys/poll.h>
#include <utility>
#include <vector>
#include <algorithm>
#include <unordered_map>
#include <cctype>

#include "redis_server.hpp"
#include "async/async_request_manager.hpp"
#include "async/pending_request.hpp"
#include "client_connection.hpp"
#include "command_types.hpp"
#include "database_store.hpp"
#include "key_types.hpp"
#include "message_types.hpp"
#include "resp_encoder.hpp"
#include "stream_store.hpp"


static const std::unordered_map<DatabaseError,std::string> db_err_msg_ =
{
    {DatabaseError::NONE, ""},
    {DatabaseError::INVALID_ARGS, ""},
    {DatabaseError::INVALID_KEY, ""},
    {DatabaseError::STREAM_ENTRY_ID_ZERO, "ERR The ID specified in XADD must be greater than 0-0"},
    {DatabaseError::STREAM_ENTRY_ID_LESSER, "ERR The ID specified in XADD is equal or smaller than the target stream top item"},
    {DatabaseError::INVALID_INTEGER, "ERR value is not an integer or out of range"}
};

std::optional<Deadline> RedisServer::parseDeadline(const std::string& deadline_raw)
{
    if(deadline_raw == "0")
        return std::nullopt;

    double timeout_s = std::stod(deadline_raw);
    int timeout_ms = static_cast<int>(timeout_s*1000.0);

    return std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
}

std::optional<Deadline> RedisServer::parseDeadlineMs(const std::string& deadline_raw)
{
    if(deadline_raw == "0")
        return std::nullopt;

    int timeout_ms = std::stoi(deadline_raw);

    return std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
}

RedisServer::RedisServer()
{
    port = PORTNO;
    server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd < 0) {
        std::cerr << "Failed to create server socket\n";
        throw std::runtime_error("Failed to create server socket");
    }

    // Since the tester restarts your program quite often, setting SO_REUSEADDR
    // ensures that we don't run into 'Address already in use' errors
    int reuse = 1;
    if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0) {
        close(server_fd);
        std::cerr << "setsockopt failed\n";
        throw std::runtime_error("setsockopt failed");
        
    }
}

bool RedisServer::launchServer()
{
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(port);
  
    if (bind(server_fd, (struct sockaddr *) &server_addr, sizeof(server_addr)) != 0) 
    {
        std::cerr << "Failed to bind to port 6379\n";
        return false;
    }
  
    int connection_backlog = 5;
    if (listen(server_fd, connection_backlog) != 0) 
    {
        std::cerr << "listen failed\n";
        return false;
    }
    std::cout << "Waiting for a client to connect...\n";

    // You can use print statements as follows for debugging, they'll be visible when running tests.
    std::cout << "Logs from your program will appear here!\n";
    return true;
}


bool RedisServer::connectNonBlockingClient()
{
    socklen_t client_addr_len = sizeof(client_addr);
    int client_fd = accept(server_fd, (struct sockaddr *) &client_addr,&client_addr_len);
    
    if(client_fd < 0)
    {
        std::cerr << "accept failed!" << std::endl;
        return false;
    }

    // make connection non-blocking
    int flags = fcntl(client_fd,F_GETFL,0);
    if( (flags <0) || (fcntl(client_fd,F_SETFL,flags| O_NONBLOCK) < 0) )
    {
        std::cerr << "Failed to set client socket to non-blocking" << std::endl;
        close(client_fd);
        return false;
    }
    
    clients.emplace_back(std::make_shared<ClientConnection>(client_fd, *this));

    std::cout << "Client connected\n";
    return true;
}


int RedisServer::generateValidFds(std::vector<pollfd>& poll_fds)
{
    poll_fds.clear();   
    poll_fds.push_back({server_fd,POLLIN, 0});

    // remove invalid/ closed client connections 
    std::erase_if(clients,[](const std::shared_ptr<ClientConnection>& conn){return !conn->isValid();});
    for (const auto& client_connection: clients)
    {
        short events = (client_connection->isBlocked())?0:POLLIN;
        
        poll_fds.push_back({client_connection->getFd(),events,0});
    }
    return poll_fds.size();
}

void RedisServer::runEventLoop()
{
    if(is_polling)
    {
        std::cerr << "server event loop already running" << std::endl;
        return;
    }

    // right now the server is single threaded, so this should be safe
    // reconsider changing such status variables to atomic/inside lock, when moving to multithreaded design
    is_polling = true; 
    while(true)
    {
        std::vector<pollfd> poll_fds;
        int active_requests = generateValidFds(poll_fds);

        unblockTimedoutClients();

        int timeout = async_manager_.earliestClientTimoutMs();

        int ready_count = poll(poll_fds.data(), poll_fds.size(), timeout);
        if(ready_count < 0)
        {
            // TODO: handle interrupted by a signal case in future
            if ( errno == EINTR )
                continue;

            std::cerr << "Poll failed" << std::endl;
            break;
        }

        if(poll_fds[0].revents & POLLIN)
        {
            if (!connectNonBlockingClient())
                std::cerr << "new client connection failed!" << std::endl;
            // connectNonBlockingClient already pushes the client_fd to clients[],
            // so it can be picked in poll_fds in next iteration
            // so I will not push it to poll_fds here   
        }

        if (poll_fds[0].revents & (POLLERR | POLLHUP | POLLNVAL) )
        {
            std::cerr << "Listening socket reported error!" << std::endl;
            break;
        }

        for(std::size_t i=1; i<poll_fds.size(); i++)
        {
            if( (!clients[i-1]->isBlocked()) && (poll_fds[i].revents & POLLIN) )
            {
                if(!clients[i-1]->serveRequest())
                {
                    clients[i-1]->closeConnection();
                }
                else
                { 
                    //if (async_manager_.requestPending())
                    //    async_manager_.registerPendingRequest(clients[i-1]);
                    /*else*/ if (async_manager_.hasUnblockableClients())
                        serveBlockedClients();
                }
            }
            if (poll_fds[i].revents & (POLLERR | POLLHUP | POLLNVAL) ) 
                clients[i-1]->closeConnection();
        }
    }
}

CommandResult RedisServer::queueCommand(const std::vector<std::string>& cmd,ClientConnection& client)
{
    CommandResult response;

    if(client.isTransactionMode())
    {
        client.queueCommand(cmd);
        response.result = "QUEUED";
        response.type = MsgType::SIMPLE;
    }
    return response;
}

CommandResult RedisServer::processCommand( const std::vector<std::string>& cmd,ClientConnection& client)
{
    CommandResult response;

    if(cmd.empty())
    {
        response.type = MsgType::EMPTY;
        return response;
    }

    Command command = toCommand(cmd[0]);

    if(client.isTransactionMode() && !isControlCommandType(command) )
        return queueCommand(cmd, client);

    return executeCommand(cmd,client);
}

CommandResult RedisServer::executeCommand(const std::vector<std::string>& cmd,ClientConnection& client)
{
    Command command = toCommand(cmd[0]);
    CommandResult response;

    switch (command) 
    {
        case Command::PING:
        {
            response.result = "PONG";
            response.type = MsgType::SIMPLE;
            break;
        }
        case Command::ECHO:
        {
            if(cmd.size() == 2)
            {
                response.result = cmd[1];
                response.type = MsgType::BULK;
            }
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
                return handleListPop(cmd[1],false);
            if(cmd.size() == 3)
            {
                int expected_multi_count = std::stoi(cmd[2]);
                return handleListPop(cmd[1],false,expected_multi_count);
            }
            break;
        }
        case Command::BLPOP:
        {            
            if(cmd.size() == 3)
            {
                response =  handleListPop(cmd[1],true,1);
                if(response.type == MsgType::DEFER)
                {
                    response.result = cmd[2];

                    std::optional<Deadline> deadline = parseDeadline(cmd[2]);
                    async_manager_.createRequest(client.getClientSharedRef(),cmd[1], cmd[0], {}, deadline);
                }
            }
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
            {
                return handleStreamAdd(cmd);
            }
            break;
        }
        case Command::XRANGE:
        {
            if(cmd.size() == 4)
            {
                return handleStreamRange(cmd);
            }
            break;
        }
        case Command::XREAD:
        {
            if(cmd.size() >= 4)
            {
                return handleStreamReads(cmd,client.shared_from_this());
            }
        }
        case Command::INCR:
        {
            if(cmd.size() == 2)
            {
                return handleKeyIncrement(cmd[1]);
            }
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
            if(cmd.size() == 2)
                return handleWatch(cmd[1]/*,client*/);
        }
        default:
        {

        }
    }

    //std::cout << cmd[0] << std::endl;
    return response;
}

CommandResult RedisServer::handleGetType(const std::string& keyname)
{
    CommandResult response;

    response.result = db_.getKeyType(keyname);
    response.type = MsgType::SIMPLE;

    return response;
}

CommandResult RedisServer::handleGetKey(const std::string& keyname)
{
    CommandResult response;

    if(db_.getValue(keyname, response.result))
        response.type = MsgType::BULK;
    else
        response.type =  MsgType::EMPTY;
    return response;
}

CommandResult RedisServer::handleSetKey(const std::vector<std::string>& cmd)
{
    CommandResult response;

    if(cmd.size() >=3)
    {
        if(cmd.size() == 3)
        {
            db_.setValue(cmd[1],cmd[2]); 
            response.result = "OK";
            response.type = MsgType::SIMPLE;
        }
        else if(cmd.size() == 5)
        {
            int duration  = std::stoi(cmd[4]);

            response.result = "OK";
            response.type =  MsgType::SIMPLE;
            if(cmd[3] == "EX")
            {
                db_.setValue(cmd[1],cmd[2],duration,ExpiryTimeUnit::SECONDS);
            }
            else if(cmd[3] == "PX")
            {
                db_.setValue(cmd[1], cmd[2], duration,ExpiryTimeUnit::MILLISECONDS);
            }
            else {
                response.result = "";
                response.type = MsgType::INVALID;
            }
        }
    }
    return response;
}

CommandResult RedisServer::handleKeyIncrement(const std::string& keyname)
{
    CommandResult response; 

    DatabaseError error_code = db_.incrementValue(keyname, response.result);

    if(error_code == DatabaseError::NONE)
        response.type = MsgType::INTEGER;
    else
    {
        response.result = db_err_msg_.at(error_code);
        response.type = MsgType::ERROR;
    }
    return response;
}

CommandResult RedisServer::handleListLength(const std::string& listname)
{
    CommandResult response;

    std::size_t list_size = db_.getListSize(listname);

    response.result = std::to_string(list_size);
    response.type = MsgType::INTEGER;
    return response;
}

CommandResult RedisServer::handleListPush(bool front,const std::vector<std::string>& cmd)
{
    CommandResult response;
    int list_size = -1;
    int items_size = 0;
    if ( (cmd.size() >= 3) )
    {
        std::vector<std::string> items(cmd.begin()+2,cmd.end());
        if(front)
        {
            list_size = db_.pushFront(cmd[1], items);
        }
        else
        {
            list_size = db_.pushBack(cmd[1], items);
        }

        if(list_size != -1)
        {
            response.result = std::to_string(list_size);
            response.type = MsgType::INTEGER;

            // Notify on every new push
            async_manager_.notifyResourceAvailable(cmd[1],KeyType::LIST);
        }
    }
    return response;
}

CommandResult RedisServer::handleListPop(const std::string& listname,bool is_blocking,int array_count)
{
    CommandResult response;
    response.type = MsgType::EMPTY;

    array_count = (is_blocking)?1:array_count;

    response.result_array =  db_.popFront(listname,is_blocking,array_count);

    if(!response.result_array.size())
        return response;
    
    // single non-blocking pop
    if(array_count == 0)
    {
        response.result = response.result_array[0];
        response.type = MsgType::BULK;
    }
    else 
    {
        response.type = MsgType::ARRAY;
        if(is_blocking && (response.result_array.size() == 1) )
        {
            response.type = MsgType::DEFER;
        }
    }
    return response;
}

CommandResult RedisServer::handleLeftRange(const std::string& listname,int start, int stop)
{
    CommandResult response;
    response.result_array = db_.getListRange(listname,start,stop);
    response.type = MsgType::ARRAY;

    return response;
}

CommandResult RedisServer::handleStreamAdd(const std::vector<std::string>& cmd)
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
            response.result = entry_id;
            response.type = MsgType::BULK;
            async_manager_.notifyResourceAvailable(stream_name, KeyType::STREAM);
        }
        else 
        {
            response.result = db_err_msg_.at(ret);
            response.type = MsgType::ERROR;
        }
    }
    return response;
}

CommandResult RedisServer::handleStreamRange(const std::vector<std::string>& cmd)
{
    CommandResult response;

    if(cmd.size() != 4)
        return response;

    const std::string& stream_name = cmd[1];
    const std::string& start_id = cmd[2];
    const std::string& end_id = cmd[3];

    std::vector<StreamEntry> entries = db_.getStreamRange(stream_name, start_id, end_id);

    // TODO: convert result into CommandResult response
    response.result = RESPEncoder::encodeStream(entries);
    response.type = MsgType::RAW;

    return response;
}

CommandResult RedisServer::handleStreamReads(const std::vector<std::string>& cmd,std::shared_ptr<ClientConnection> client)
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

    if(response.type == MsgType::DEFER)
    {
        async_manager_.createRequest(client,kv_pairs[0], cmd[0], kv_pairs, RedisServer::parseDeadlineMs(cmd[2]));
    }
    return response;
}

CommandResult RedisServer::getStreamReadsArray(std::vector<std::string>& key_entries ,bool is_blocking )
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
        {
            response.type = MsgType::DEFER;
            return response;
        }

        std::string result = "*2\r\n" 
                            + RESPEncoder::encodeMsg(stream_name,MsgType::BULK) 
                            + RESPEncoder::encodeStream(entries);

        stream_results.push_back(std::move(result));
    }
    response.result = RESPEncoder::encodeRawArray(stream_results);
    response.type = MsgType::RAW;

    return response;
}

void RedisServer::serveBlockedClients()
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


bool RedisServer::executeBlockedRequest(std::shared_ptr<PendingRequest>& request)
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
        response = handleListPop(request->key, true );
    }
    else if (request->cmd == "XREAD") 
    {
        response = getStreamReadsArray(request->cmd_args,true);
    }
    else {
        return false;
    }
    
    if(response.type == MsgType::DEFER)
        return false;
    
    async_manager_.completeRequest(request);
    client->handleResponse(response);
    return true;

}

void RedisServer::unblockTimedoutClients()
{
    auto requests = async_manager_.expireOverdueRequests();

    for(auto& request : requests)
    {
        if(auto client = request->client.lock())
        {
            client->handleResponse(NULL_RESPONSE);
        }
    }
}

CommandResult RedisServer::handleStartMulti(ClientConnection& client)
{
    CommandResult response;
    if(!client.isTransactionMode())
    {
        client.createTransaction();
        response.type = MsgType::SIMPLE;
        response.result = "OK";
    }
    return response;
    
}

CommandResult RedisServer::handleMultiExec(ClientConnection& client)
{
    CommandResult response;
    
    if(client.isTransactionMode())
    {
        std::vector<std::string> encoded_responses;
        std::queue<CommandString> commands = client.getTransactionQueue();

        encoded_responses.reserve(commands.size());
        while(!commands.empty())
        {
            CommandResult cmd_response = executeCommand(commands.front(),client);
            
            if(cmd_response.type != MsgType::DEFER)
                encoded_responses.push_back(RESPEncoder::encodeResponse(cmd_response));
            commands.pop();
        }

        response.result = RESPEncoder::encodeRawArray(encoded_responses);
        response.type = MsgType::RAW;
    }
    else 
    {
        response.type = MsgType::ERROR;
        response.result = "ERR EXEC without MULTI";
    }
    return response;
}

CommandResult RedisServer::handleDiscard(ClientConnection& client)
{
    CommandResult response;
    if(client.discardTransaction())
    {
        response.result = "OK";
        response.type = MsgType::SIMPLE;
    }
    else 
    {
        response.result = "ERR DISCARD without MULTI";
        response.type = MsgType::ERROR;
    }
    return response;
}

CommandResult RedisServer::handleWatch(const std::string& keyname/*, ClientConnection& client*/)
{
    CommandResult response;

    response.result = "OK";
    response.type = MsgType::SIMPLE;

    return response;
}

RedisServer::~RedisServer()
{
    if(server_fd >= 0)
        close(server_fd);
}