#include "stream_store.hpp"
#include <cstddef>
#include <cstdint>
#include <chrono>
#include <string>
#include <limits>
#include <sys/types.h>
#include <vector>

static int64_t get_current_timestamp_ms()
{
    auto now_ms = std::chrono::system_clock::now().time_since_epoch();
    return std::chrono::duration_cast<std::chrono::milliseconds>(now_ms).count();
}

EntryId EntryId::rangeStart(const std::string& raw_id)
{
    EntryId entry_id;
    std::size_t pos = raw_id.find("-");

    if(pos == std::string::npos)
    {
        entry_id.milliseconds = std::stoi(raw_id);
        entry_id.sequence = 0;
    }
    else 
    {
        entry_id.milliseconds = std::stoi(raw_id.substr(0,pos));
        entry_id.sequence = std::stoi(raw_id.substr(pos+1));
    }
    return entry_id;
}

EntryId EntryId::rangeEnd(const std::string& raw_id)
{
    EntryId entry_id;
    std::size_t pos = raw_id.find("-");

    if(pos == std::string::npos)
    {
        entry_id.milliseconds = std::stoi(raw_id);
        entry_id.sequence = std::numeric_limits<uint64_t>::max();
    }
    else 
    {
        entry_id.milliseconds = std::stoi(raw_id.substr(0,pos));
        entry_id.sequence = std::stoi(raw_id.substr(pos+1));
    }
    return entry_id;
}

StreamErr Stream::addEntry(std::string& entryid_str,const std::vector<std::string>& kv_pairs)
{
    if((kv_pairs.size()%2) )
        return StreamErr::INVALID_ARGS;
    
    EntryId new_id = parseEntryId(entryid_str);

    if(!new_id.isValid())
        return StreamErr::ENTRY_ID_ZERO;

    //Stream& stream = streams_[stream_name];

    if(validateEntryId(new_id) != StreamErr::NONE)
        return StreamErr::ENTRY_ID_LESSER;

    // set new entry ID
    StreamEntry stream_entry;
    stream_entry.entry_id = new_id; 
    entryid_str = new_id.toString();

    // Set all key-value pairs
    auto key = kv_pairs.begin();
    while(key != kv_pairs.end())
    {
        auto value = key+1;
        stream_entry.kvalues.emplace_back(*key,*value);
        key +=2;
    }
 
    stream_.push_back(std::move(stream_entry));

    return StreamErr::NONE;
}

EntryId Stream::parseEntryId(const std::string& entryid_raw)
{
    EntryId entry_id;
    EntryId prev_id = getLastEntryId();

    std::size_t pos = entryid_raw.find('-');
    
    if(pos == std::string::npos)
    {
        if(entryid_raw == "*")
        {
            uint64_t timestamp_ms = get_current_timestamp_ms();
            if(timestamp_ms == prev_id.milliseconds )
                entry_id.sequence = prev_id.sequence + 1;

            entry_id.milliseconds = timestamp_ms;
        }
        return entry_id;
    }

    // TODO: make more robust for exception safety
    entry_id.milliseconds = std::stoi(entryid_raw.substr(0,pos));
    std::string seqno = entryid_raw.substr(pos+1);
    if(seqno == "*")
    {
        entry_id.sequence = (prev_id.milliseconds == entry_id.milliseconds)
                                ?prev_id.sequence + 1: 0;
    }
    else 
    {
        entry_id.sequence = std::stoi(seqno);
    }
    return entry_id;
}

StreamErr Stream::validateEntryId(const EntryId& new_entryid) const
{
    if (!new_entryid.isValid())
        return StreamErr::ENTRY_ID_ZERO;

    // get last entryid of the stream
    if(!stream_.empty())
        return (new_entryid > stream_.back().entry_id)?StreamErr::NONE : StreamErr::ENTRY_ID_LESSER;

    return StreamErr::NONE;
}

EntryId Stream::getLastEntryId() const
{
    return (stream_.empty())?zero_id_:stream_.back().entry_id;
}

bool Stream::empty() const
{
    return stream_.empty();
}

/*
StreamErr Stream::addEntry(std::string& entryid_str,const std::vector<std::string>& kv_pairs)
{
    if((kv_pairs.size()%2) )
        return StreamErr::INVALID_ARGS;

    EntryId prev_id = getLastEntryId();
    
    EntryId new_id = parseEntryId(entryid_str,prev_id);

    if(!new_id.isValid())
        return StreamErr::ENTRY_ID_ZERO;

    Stream& stream = streams_[stream_name];

    if(validateEntryId(new_id,stream) != StreamErr::NONE)
        return StreamErr::ENTRY_ID_LESSER;

    // set new entry ID
    StreamEntry stream_entry;
    stream_entry.entry_id = new_id; 
    entryid_str = new_id.toString();

    // Set all key-value pairs
    auto key = kv_pairs.begin();
    while(key != kv_pairs.end())
    {
        auto value = key+1;
        stream_entry.kvalues.emplace_back(*key,*value);
        key +=2;
    }
 
    stream.push_back(std::move(stream_entry));

    return StreamErr::NONE;
}

EntryId StreamStore::parseEntryId(const std::string& entryid_raw, const EntryId& entryid_prev)
{
    EntryId entry_id;
    std::size_t pos = entryid_raw.find('-');
    
    if(pos == std::string::npos)
    {
        if(entryid_raw == "*")
        {
            uint64_t timestamp_ms = get_current_timestamp_ms();
            if(timestamp_ms == entryid_prev.milliseconds )
                entry_id.sequence = entryid_prev.sequence + 1;

            entry_id.milliseconds = timestamp_ms;
        }
        return entry_id;
    }

    entry_id.milliseconds = std::stoi(entryid_raw.substr(0,pos));
    std::string seqno = entryid_raw.substr(pos+1);
    if(seqno == "*")
    {
        entry_id.sequence = (entryid_prev.milliseconds == entry_id.milliseconds)
                                ?entryid_prev.sequence + 1: 0;
    }
    else 
    {
        entry_id.sequence = std::stoi(seqno);
    }
    return entry_id;
}

StreamErr StreamStore::validateEntryId(const EntryId& new_entryid,const Stream& stream) const
{
    if (!new_entryid.isValid())
        return StreamErr::ENTRY_ID_ZERO;

    // get last entryid of the stream
    if(!stream.empty())
        return (new_entryid > stream.back().entry_id)?StreamErr::NONE : StreamErr::ENTRY_ID_LESSER;

    return StreamErr::NONE;
}

EntryId Stream::getLastEntryId(const std::string& stream_name)
{
    EntryId last_id;

    if(stream_name.empty())
        return last_id;

    auto it = streams_.find(stream_name);

    if(it != streams_.end())
    {
        Stream &stream = it->second;
        if(!stream.empty())
            return stream.back().entry_id;
    }

    return last_id;
}
*/

std::vector<StreamEntry> Stream::getEntriesRange(const std::string& start_id,const std::string& end_id)
{
    if(start_id.empty() || end_id.empty())
        return {};

    EntryId start_entryid = EntryId::rangeStart(start_id);
    EntryId end_entryid = EntryId::rangeEnd(end_id);

    auto start = stream_.begin();

    // TODO, revisit logic
    while( (start != stream_.end()) && (start_entryid > start->entry_id) )
        start++;

    auto end = start;
    while ( (end != stream_.end()) && !(end->entry_id > end_entryid) ) 
    {
        end++;
    }
    return std::vector<StreamEntry>(start, end);
}