import math


def calc_slot_layout(epoch: int, base: int = 2) -> list[int]:

    # remaining epochs to cover
    remaining = epoch
    current_epoch = 1

    # result list
    result = [current_epoch]
    while remaining != 0:

        # find largest 2-power that fits
        new_length = base**math.floor(math.log(remaining) / math.log(base))

        # update
        current_epoch += new_length
        remaining -= new_length

        result.append(current_epoch)

    return result


def calc_merges(epoch: int, base: int = 2) -> list[int]:

    slots_old = calc_slot_layout(epoch-1, base)
    slots_old.append(epoch+1)

    result = []
    while True:
        length = len(slots_old)
        if length <= base:
            break

        # check if last base slots have same length
        diff1 = slots_old[length-1] - slots_old[length-2]
        diff2 = slots_old[length-1 - base+1] - slots_old[length-1 - base]

        if diff1 == diff2:
            result.append(list(range(length-base-1, length-1)))
            for _ in range(base-1):
                slots_old.pop(-2)
        else:
            break

    return result



i = 103
base = 2
print(f"layout for epoch={i}", calc_slot_layout(i, base))
print(f"layout for epoch={i+1}", calc_slot_layout(i+1, base))
print(f"merges for epoch={i+1}", calc_merges(i+1, base))

