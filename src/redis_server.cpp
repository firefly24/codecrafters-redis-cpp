#include <cstddef>
#include <cstdint>
#include <iostream>
#include <memory>
#include <netdb.h>
#include <ostream>
#include <stdexcept>
#include <poll.h>
#include <cerrno>
#include <fcntl.h>
#include <string>
#include <sys/fcntl.h>
#include <sys/poll.h>
#include <sys/socket.h>
#include <vector>
#include <cctype>

#include "redis_server.hpp"
#include "async/async_request_manager.hpp"
#include "async/pending_request.hpp"
#include "client_connection.hpp"
#include "database_store.hpp"
#include "message_types.hpp"
#include "replication_manager.hpp"


RedisServer::RedisServer(uint64_t portno, bool isreplica,std::string master_host, uint64_t master_port): 
                            port((portno == 0)?PORTNO:portno),
                            db_(), 
                            async_manager_(),
                            replicator_(port,isreplica,master_host,master_port),
                            cmd_processor_(db_,async_manager_,replicator_,*this)
{
    //port = (portno == 0)?PORTNO:portno;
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

    if(replicator_.isReplica())
    {
        //std::cout << "current server is replica" << std::endl;
        if(replicator_.connectToMaster())
        {
            int master_fd = replicator_.getMasterFd();
            registerConnection(master_fd,ConnectionType::MASTER_SERVER);
        //    std::cout << "registerd master connection" << std::endl;
        }
        else
        {
            std::cerr << "connect to master failed" << std::endl;
            return false;
        }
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
    
    //connections.emplace_back(std::make_shared<ClientConnection>(client_fd, *this));
    registerConnection(client_fd, ConnectionType::CLIENT);

    std::cout << "Client connected\n";
    return true;
}

std::shared_ptr<ClientConnection> RedisServer::registerConnection(int fd, ConnectionType type)
{
    if(fd < 0)
        return nullptr;

    auto connection = std::make_shared<ClientConnection>(fd,*this,type);
    connections.emplace_back(connection);

    //std::cout << type << std::endl;

    //if(type == ConnectionType::REPLICA_SERVER)
    //    replicator_.registerReplicaServer(connection);
    return connection;
}

int RedisServer::generateValidFds(std::vector<pollfd>& poll_fds)
{
    poll_fds.clear();   
    poll_fds.push_back({server_fd,POLLIN, 0});

    // remove invalid/ closed client connections 
    std::erase_if(connections,[](const std::shared_ptr<ClientConnection>& conn){return !conn->isValid();});
    for (const auto& client_connection: connections)
    {
        short events = 0;

        if(!client_connection->isBlocked() && !client_connection->hasPendingOutput())
            events |= POLLIN;
        if(client_connection->hasPendingOutput())
            events |= POLLOUT;
        //short events = (client_connection->isBlocked())?0:POLLIN;
        
        poll_fds.push_back({client_connection->getFd(),events,0});
    }
    return poll_fds.size();
}

void RedisServer::runEventLoop()
{
    // TODO: how to do polling/event loop for replica server, to send/receive from master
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
            if( /*(!clients[i-1]->isBlocked()) &&*/ (poll_fds[i].revents & POLLIN) )
            {
                if(!connections[i-1]->serveRequest())
                {
                    connections[i-1]->closeConnection();
                }
                else
                { 
                    if (async_manager_.hasUnblockableClients())
                        cmd_processor_.serveBlockedClients();
                }
            }

            if(poll_fds[i].revents & POLLOUT)
            {
                if(!connections[i-1]->resumeSendResponse())
                    connections[i-1]->closeConnection();
            }
            
            if (poll_fds[i].revents & (POLLERR | POLLHUP | POLLNVAL) ) 
                connections[i-1]->closeConnection();
        }
    }
}

CommandResult RedisServer::processCommand( const std::vector<std::string>& cmd,ClientConnection& client)
{
    return cmd_processor_.processCommand(cmd, client);
}

void RedisServer::unblockTimedoutClients()
{
    auto requests = async_manager_.expireOverdueRequests();

    for(auto& request : requests)
    {
        if(auto client = request->client.lock())
            client->handleResponse(NULL_RESPONSE);
    }
}

RedisServer::~RedisServer()
{
    if(server_fd >= 0)
        close(server_fd);
}