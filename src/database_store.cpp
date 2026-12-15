#include "database_store.hpp"
#include "key_types.hpp"
#include "stream_store.hpp"
#include <charconv>
#include <cstdint>
#include <limits>
#include <string>


uint64_t Database::assignNewKeyVersion()
{
    return ++global_version_;
}

uint64_t Database::getKeyVersion(const std::string& keyname)
{
    auto it = strings.find(keyname);

    if(it == strings.end())
    {
        // reserve version 0 for only those watched keys that don't exist yet
        return 0;
    }

    return it->second.version;
}

bool Database::expireKey(const std::string& key)
{
    auto it = strings.find(key);

    if(it == strings.end())
        return false;

    StringRecord& record = it->second;
    if( record.expiry.has_value() )
    {
        // NOTE: Lazy expiration strateigy
        auto now = std::chrono::steady_clock::now();
        if(now >= *record.expiry)
        {
            // delete expired entry
            strings.erase(it);
            key_types.erase(key);
            return true;
        }
    }
    return false;
}

std::string Database::getKeyType(const std::string& keyname)
{
    KeyType keytype = KeyType::NONE;

    if(keyname.empty())
        return toTypeName(KeyType::NONE);

    expireKey(keyname);

    auto it = key_types.find(keyname);

    keytype = (it != key_types.end())?it->second:KeyType::NONE;
    
    return toTypeName(keytype);
}


void Database::setKeyType(const std::string& keyname, KeyType type)
{
    // TODO: check if the key's type already exists and keytype validation
    if(!keyname.empty())
        key_types[keyname] = type;   
}

bool Database::getValue(const std::string& key, std::string& value)
{
    expireKey(key);
    
    auto it = strings.find(key);

    if(it == strings.end())
        return false;

    value = it->second.value;
    return true;
}

void Database::setValue(const std::string& key,const std::string& value, 
            int expiry, 
            ExpiryTimeUnit unit)
{
    if(key.empty())
        return;

    StringRecord record;
    record.value = value;
    record.version = assignNewKeyVersion();

    if(expiry != -1)
    {
        if(unit == ExpiryTimeUnit::MILLISECONDS)
            record.expiry = std::chrono::steady_clock::now() + std::chrono::milliseconds(expiry);
        else
            record.expiry = std::chrono::steady_clock::now() + std::chrono::seconds(expiry);
    }
    strings[key] = std::move(record);

    setKeyType(key, KeyType::STRING);
}

DatabaseError Database::incrementValue(const std::string& key, std::string& updated_value)
{
    std::uint64_t current_value = 0;
    std::string old_value;
    if(getValue(key,old_value))
    {
        auto [ptr,ec] = std::from_chars(old_value.data(),
                                                        old_value.data()+old_value.size(),
                                                        current_value);

        if( (ec != std::errc{}) 
            || ptr != old_value.data() + old_value.size() 
            || (current_value == std::numeric_limits<std::uint64_t>::max()) )
        {
            return DatabaseError::INVALID_INTEGER;
        }
    }
    updated_value = std::to_string(current_value + 1);

    setValue(key, updated_value);

    return DatabaseError::NONE;
}

// for list type
int Database::pushFront(const std::string& listname,const std::vector<std::string>& elements)
{
    if(listname.empty())
        return -1;

    if(elements.empty())
        return 0;

    ListRecord& list = lists[listname];

    setKeyType(listname, KeyType::LIST);

    // permit empty element string for now, unless specified later
    list.insert(list.begin(), elements.rbegin(),elements.rend());

    return list.size();
}

int Database::pushBack(const std::string& listname,const std::vector<std::string>& elements)
{
    if(listname.empty())
        return -1;

    if(elements.empty())
        return 0;

    ListRecord& list = lists[listname];

    setKeyType(listname, KeyType::LIST);

    list.insert(list.end(),elements.begin(),elements.end());

    return list.size();
}

std::vector<std::string> Database::popFront(const std::string& listname,int count)
{
    if(listname.empty())
        return {};

    std::vector<std::string> elements = {};

    auto it = lists.find(listname);

    if(it == lists.end())
        return elements;

    ListRecord& list = it->second;
    count = std::min(std::max(count,1),(int)list.size());

    if(!count)
        return elements;

    elements.insert(elements.end(), list.begin(),(list.begin()+count));
    list.erase(list.begin(),list.begin()+count);

    if(list.empty())
    {
        key_types.erase(listname);
        lists.erase(it);
    }
    return elements;
}

std::vector<std::string> Database::getListRange(const std::string& listname,int start,int stop)
{
    if(listname.empty())
        return {};
    
    auto it = lists.find(listname);
    if( it == lists.end() )
        return {};
    
    const ListRecord& list = it->second;

    int list_size = (int)list.size();

    if( start<0 )
        start = std::max(0,start+list_size);
    if( stop<0 )
        stop = std::max(0,stop+list_size);

    stop = std::min(stop, list_size - 1) ;

    if( (start >= list_size))
        return {};

    if( start > stop )
        return {};

    return std::vector(list.begin()+start, list.begin()+ stop+1);
}

std::size_t Database::getListSize(const std::string& listname)
{
    if(listname.empty())
        return 0;

    auto it = lists.find(listname);

    if(it == lists.end()) 
        return 0;

    return it->second.size();
}

DatabaseError Database::addStreamEntry(const std::string& stream_name,std::string& entry_id,const std::vector<std::string>& kv_pairs)
{
    if(stream_name.empty()) 
        return DatabaseError::INVALID_KEY;

    if (kv_pairs.size()%2 )
        return DatabaseError::INVALID_ARGS;

    Stream& stream = streams[stream_name];

    StreamErr ret = stream.addEntry(entry_id,kv_pairs);

    if(ret != StreamErr::NONE)
    {  
        if(stream.empty())
            streams.erase(stream_name);

        if(ret == StreamErr::ENTRY_ID_LESSER)
            return DatabaseError::STREAM_ENTRY_ID_LESSER;
        if(ret == StreamErr::ENTRY_ID_ZERO)
            return DatabaseError::STREAM_ENTRY_ID_ZERO;
        if(ret == StreamErr::INVALID_ARGS)
            return DatabaseError::INVALID_ARGS;
    }
    setKeyType(stream_name, KeyType::STREAM);
    return DatabaseError::NONE;
}


std::vector<StreamEntry> Database::getStreamRange(const std::string& stream_name,const std::string& start_id,const std::string& end_id)
{
    if(stream_name.empty()) 
        return {};

    auto it = streams.find(stream_name);

    if(it == streams.end())
        return {};

    return it->second.getEntriesRange(start_id, end_id);

}

std::vector<StreamEntry> Database::getStreamEntriesFrom(const std::string& stream_name, std::string& start_from)
{
    if(stream_name.empty())
    {
        if(start_from == "$")
            start_from = "0-0";
        return {};
    }

    auto it = streams.find(stream_name);

    if(it == streams.end())
    {        
        if(start_from == "$")
            start_from = "0-0";
        return {};
    }

    if(start_from == "$")
    {
        start_from = it->second.getLastEntryId().toString();
        return {};
    }

    return it->second.getEntriesAfter(start_from);
}

std::size_t Database::getStreamSize(const std::string& stream_name)
{
    auto it = streams.find(stream_name);

    if(it == streams.end())
        return 0;
    
    return it->second.size();
}