#pragma once

#include <chrono>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <queue>
#include <memory>
#include <vector>

class ClientConnection;

using BlockedClientRef = std::weak_ptr<ClientConnection>;

/*
class ClientManager
{

private:
    std::unordered_map<std::string,std::queue<BlockedClientRef>> waiting_clients;
public:

    void registerWaitingClient(const std::string& listname,BlockedClientRef client);

    std::shared_ptr<ClientConnection> getNextBlockedRef(const std::string& listname);

};
*/
