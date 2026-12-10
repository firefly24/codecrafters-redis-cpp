#include "client_manager.hpp"
#include "client_connection.hpp"

/*
void ClientManager::registerWaitingClient(const std::string& listname,BlockedClientRef client)
{
    if(listname.empty())
        return;

    waiting_clients[listname].push(std::move(client));
}

std::shared_ptr<ClientConnection> ClientManager::getNextBlockedRef(const std::string& listname)
{
    auto it = waiting_clients.find(listname);
    if(it != waiting_clients.end())
    {
        std::queue<BlockedClientRef>& waiters = it->second;
        while(!waiters.empty())
        {
            auto client = waiters.front().lock();
            waiters.pop();

            if(client && client->isBlocked())
                return client;
        }
        
        if(waiters.empty())
            waiting_clients.erase(it);
    }
    return nullptr;
}
    */