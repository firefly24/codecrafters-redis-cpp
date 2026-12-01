#include "stream_store.hpp"



StreamErr StreamStore::addEntry(const std::string& stream_name,std::string& entryid_str,const std::vector<std::string>& kv_pairs)
{
    if(stream_name.empty() || (kv_pairs.size()%2) )
        return StreamErr::INVALID_ARGS;

    EntryId prev_id = getLastEntryId(stream_name);
    
    EntryId new_id = parseEntryId(entryid_str,prev_id);

    if(!new_id.isValid())
        return StreamErr::ENTRY_ID_ZERO;

    Stream& stream = streams_store[stream_name];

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
        // TODO auto generate entryid
    }
    else
    {
        entry_id.milliseconds = std::stoi(entryid_raw.substr(0,pos));
        std::string seqno = entryid_raw.substr(pos+1);
        if(seqno == "*")
        {
            // TODO: auto generate seqno
            if(entryid_prev.milliseconds == entry_id.milliseconds)
            {
                entry_id.sequence = entryid_prev.sequence + 1;
            }
            else 
            {
                entry_id.sequence = 0;
            }
        }
        else 
        {
            entry_id.sequence = std::stoi(seqno);
        }
    }
    return entry_id;
}

StreamErr StreamStore::validateEntryId(const EntryId& new_entryid,const Stream& stream) const
{
    if (!new_entryid.isValid())
        return StreamErr::ENTRY_ID_ZERO;

    // get last entryid of the stream
    if(!stream.empty())
    {
        return (new_entryid > stream.back().entry_id)?StreamErr::NONE : StreamErr::ENTRY_ID_LESSER;
    }
    return StreamErr::NONE;
}

EntryId StreamStore::getLastEntryId(const std::string& stream_name)
{
    EntryId last_id;

    if(stream_name.empty())
        return last_id;

    auto it = streams_store.find(stream_name);

    if(it != streams_store.end())
    {
        Stream &stream = it->second;
        if(stream.empty())
            return last_id;

        return stream.back().entry_id;
    }

    return last_id;
}