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

## To try
