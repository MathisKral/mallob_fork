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


def calc_merges(epoch_old: int, epoch_new: int, base: int = 2) -> list[int]:

    slots_old = calc_slot_layout(epoch_old, base)

    result = []


    for i in range(epoch_old, epoch_new):
        slots_old.append(i+2)

        while True:
            length = len(slots_old)
            if length <= base:
                break

            # check if last base slots have same length
            diff1 = slots_old[length-1] - slots_old[length-2]
            diff2 = slots_old[length-1 - base+1] - slots_old[length-1 - base]

            if diff1 == diff2:
                result.append(list(range(length-base-1, length-1)))
                for _ in range(base):
                    slots_old.pop(-1)
                slots_old.append(i+2)
            else:
                break

    return result

def calc_merges2(epoch_old: int, epoch_new: int, base: int = 2) -> list[int]:

    slots_old = calc_slot_layout(epoch_old, base)

    result = []


    for i in range(epoch_old, epoch_new):
        slots_old.append(i+2)

        while True:
            length = len(slots_old)
            if length <= base:
                break

            # check if last base slots have same length
            diff1 = slots_old[length-1] - slots_old[length-2]
            diff2 = slots_old[length-1 - base+1] - slots_old[length-1 - base]

            if diff1 == diff2:
                result.append([(slots_old[i], slots_old[i+1]) for i in range(length-base-1, length-1)])
                for _ in range(base):
                    slots_old.pop(-1)
                slots_old.append(i+2)
            else:
                break

    return result


i = 55
j = 59
base = 2
print(f"layout for epoch={i}", calc_slot_layout(i, base))
print(f"layout for epoch={j}", calc_slot_layout(j, base))
print(f"merges for epoch={j}", calc_merges(i, j, base))
print(f"merges for epoch={j}", calc_merges2(i, j, base))

