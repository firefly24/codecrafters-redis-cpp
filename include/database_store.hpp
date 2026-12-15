#pragma once 

#include <cstddef>
#include <cstdint>
#include <deque>
#include <string>
#include <unordered_map>
#include <vector>
#include <chrono>
#include <optional>

#include "key_types.hpp"
#include "stream_store.hpp"

enum class ExpiryTimeUnit
{
    MILLISECONDS,
    SECONDS
};

enum class DatabaseError{
    NONE,
    INVALID_KEY,
    INVALID_ARGS,
    STREAM_ENTRY_ID_ZERO,
    STREAM_ENTRY_ID_LESSER,
    INVALID_INTEGER,
};

template <typename ValueType>
using KeyMap = std::unordered_map<std::string, ValueType>;
using ListRecord = std::deque<std::string>;

struct StringRecord{
    std::string value;
    uint64_t version{0};
    std::optional<std::chrono::steady_clock::time_point> expiry;
};

class Database
{
 private:
    // record the datatype of each key
    KeyMap<KeyType> key_types;

    // data storage
    KeyMap<StringRecord> strings;
    KeyMap<ListRecord> lists;
    KeyMap<Stream> streams;

    // key versioning
    uint64_t global_version_{0};
 
    bool expireKey(const std::string& key);

    uint64_t assignNewKeyVersion();

 public:

    uint64_t getKeyVersion(const std::string& keyname);
    // TODO import all operation functions once structure is finalized

    // Bookkeeping for key types
    std::string getKeyType(const std::string& keyname);
    void setKeyType(const std::string& keyname, KeyType type);

    // For String types
    bool getValue(const std::string& key, std::string& value);
    void setValue(const std::string& key,const std::string& value, int expiry = -1, ExpiryTimeUnit unit = ExpiryTimeUnit::MILLISECONDS);
    DatabaseError incrementValue(const std::string& key,std::string& value);

    // for list type
    int pushFront(const std::string& listname,const std::vector<std::string>& element);
    int pushBack(const std::string& listname,const std::vector<std::string>& element);
    std::vector<std::string> popFront(const std::string& listname,int count =1);
    std::vector<std::string> getListRange(const std::string& list_name,int start,int stop);
    std::size_t getListSize(const std::string& listname);

    // for streams
    DatabaseError addStreamEntry(const std::string& stream_name,std::string& entry_id,const std::vector<std::string>& kv_pairs);
    std::vector<StreamEntry> getStreamRange(const std::string& stream_name,const std::string& start_id,const std::string& end_id);
    std::vector<StreamEntry> getStreamEntriesFrom(const std::string& stream_name, std::string& start_from);
    std::size_t getStreamSize(const std::string& stream_name);
};