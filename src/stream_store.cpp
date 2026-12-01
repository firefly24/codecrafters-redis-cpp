#include "stream_store.hpp"


StreamErr StreamStore::addEntry(const std::string& stream_name,const std::string& entry_id,const std::vector<std::string>& kv_pairs)
{
    if(stream_name.empty() || (kv_pairs.size()%2) )
        return StreamErr::INVALID_ARGS;

    EntryId new_id = parseEntryId(entry_id);

    if(!new_id.isValid())
        return StreamErr::ENTRY_ID_ZERO;

    Stream& stream = streams_store[stream_name];

    if(validateEntryId(new_id,stream) != StreamErr::NONE)
        return StreamErr::ENTRY_ID_LESSER;

    // set new entry ID
    StreamEntry stream_entry;
    stream_entry.entry_id = new_id; 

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

EntryId StreamStore::parseEntryId(const std::string& entryid_raw)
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
   // EntryId new_entryid = parseEntryId(entry_id);

    if (!new_entryid.isValid())
        return StreamErr::ENTRY_ID_ZERO;

    // get last entryid of the stream
    if(!stream.empty())
    {
        return (new_entryid > stream.back().entry_id)?StreamErr::NONE : StreamErr::ENTRY_ID_LESSER;
    }
    return StreamErr::NONE;
}
