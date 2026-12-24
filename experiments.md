# Experiments

## Trash

### Mutex

- Using 2 conditional variables.
- Separating the RingBuf and Mutex into different cache lines.

### SPSC

- Using 2 semaphores `slots` and `items` for blocking operations.

## Helped

### Mutex

- Replacing `%` to calculate the index with an increase and wrap at capacity.

### SPSC

- On small channels spin before blocking.

## To try

### Atomic Channels

- Replace the mutex+cond with a Futex.
