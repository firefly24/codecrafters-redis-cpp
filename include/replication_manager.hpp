#pragma once

#include "client_connection.hpp"
#include <cstddef>
#include <memory>
#include <string> 

static const std::string hex_rdb_snaphot = "524544495330303131fa097265646973"
                                             "2d76657205372e322e30fa0a72656469"
                                             "732d62697473c040fa056374696d65c2"
                                             "6d08bc65fa08757365642d6d656dc2b0"
                                             "c41000fa08616f662d62617365c000ff"
                                             "f06e3bfec0ff5aa2"; 

class ReplicationManager
{
private:

    uint64_t self_port_;

    // replica related
    bool is_replica_;
    std::string master_replid_;
    uint64_t master_repl_offset_;

    // master-slave related
    std::string master_host_;
    uint64_t master_port_;
    int master_fd_;

    bool sentToMaster(const std::string& msg);
    bool receiveFromMaster(std::string& expected_response);

public:

    ReplicationManager(uint64_t portno, bool isreplica,std::string master_host, uint64_t master_port);

    std::string getMasterReplId() const;
    bool connectToMaster();
    bool performHandshake();
    bool receiveRDBSnapshot();

    int releaseMasterFd();

    std::string getRDBSnapshot();

    //bool setReplica(ClientConnection& client);
    bool sendToReplica(const std::vector<std::string>& cmd);

    std::weak_ptr<ClientConnection> replica;

    bool hasReplica();

    bool sendCmdToMaster(const std::string& msg, const std::string& expected_response,std::size_t end_idx);

    bool isReplica() const;

    std::string getReplicationInfo() const;

    bool sendFullResync(ClientConnection& client);

    bool registerReplicaServer(std::shared_ptr<ClientConnection> client);

    ~ReplicationManager();
};