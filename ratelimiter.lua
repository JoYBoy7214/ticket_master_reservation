local key = KEYS[1]
local t = redis.call("time")
local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local last_timestamp = redis.call("HGET",key,"last_add_timestamps")
local timeElasped=0

if not last_timestamp then
redis.call("HSET",key,"bucket_size",ARGV[1],"avaliable_tokens",ARGV[2]-1,"refilrate",ARGV[3],"last_add_timestamps",nowMs)
return 1
else
timeElasped=math.max(0,nowMs - last_timestamp)
end
local data = redis.call("HMGET", key, "bucket_size","avaliable_tokens" ,"refilrate")
local size = tonumber(data[1])
local tokens= tonumber(data[2])
local refilrate = tonumber(data[3])

local gained_tokens = (timeElasped/1000.0)*refilrate

tokens=math.min(size,tokens+gained_tokens)

if  tokens < 1  then 
return 0
end

tokens=tokens-1
redis.call("HSET",key,"bucket_size",size,"avaliable_tokens",tokens,"refilrate",refilrate,"last_add_timestamps",nowMs)
return 1






