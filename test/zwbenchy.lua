local vk
vk = redis

local count = 1000000
local result = {}
local index = 0
local convert
local tests = 0
local numbers = {}
local inc = function()
    index = index + 1
    return index
end
local shuffle = function(array)
    -- Fisher-Yates
    local output = {}
    local random = math.random

    for index = 1, #array do
        local offset = index - 1
        local value = array[index]
        local randomIndex = offset * random()
        local flooredIndex = randomIndex - randomIndex % 1

        if flooredIndex == offset then
            output[#output + 1] = value
        else
            output[#output + 1] = output[flooredIndex + 1]
            output[flooredIndex + 1] = value
        end
    end

    return output
end

for i = 1, count do
    numbers[i] = i
end
math.randomseed(count)

numbers = shuffle(numbers)

local tocharsnum = function(num)
    return numbers[num]
end

local test = function()
    result[inc()] ={'CLEAR B', vk.call('B.CLEAR')}

    tests = tests + 1
    local t
    t = vk.call('B.MILLIS')
    for i = 1, count do
        local k = convert(i)
        -- the 'H' flag used to be accepted here and did nothing: SET parsed it into
        -- spec.hash and then overwrote that from the key space's own setting on the next
        -- line. It is refused now, like any other word SET does not know. Whether keys
        -- are hashed or ordered is a property of the space - see TODO 38
        vk.call('B.SET', k, i)
    end
    local valids = 0

    for i = 1, count do
	    local k = convert(i)
	    if vk.call('B.GET',k) == ""..i then
            valids = valids + 1
        end
	end
    assert(valids == vk.call('B.SIZE'))
	result[inc()] = {'TIME', vk.call('B.MILLIS')-t}
    result[inc()] = {'VALIDS', valids}
    result[inc()] = {'B MEM', vk.call('B.HEAPBYTES')}
    result[inc()] = {'SIZE', vk.call('B.SIZE')}
    result[inc()] = {'CLEAR B', vk.call('B.CLEAR')}
    result[inc()] = {'SAVE B', vk.call('B.SAVE')}

end


--result[inc()] = vk.call("B.CONFIG", "SET","max_memory_bytes", "80m")
-- only an empty space switches - TODO 1121
result[inc()] = {'CLEAR B', vk.call('B.CLEAR')}
result[inc()] = vk.call("B.CONFIG", "SET","ordered_keys", "off")
result[inc()] = vk.call("B.CONFIG", "SET","active_defrag", "off")
result[inc()] = vk.call("B.CONFIG", "SET","compression", "off")
result[inc()] = vk.call("B.CONFIG", "SET","save_interval", "10000000000")
result[inc()] = vk.call("B.CONFIG", "SET","max_modifications_before_save", "10000000000")
--[[ Testing ints,doubles and string key types]]
convert = tocharsnum
test()
collectgarbage()
return result