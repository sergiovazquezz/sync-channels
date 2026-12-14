# Things to try

## Mutex

- Use 2 conditional variables: `not_full` and `not_empty`.
- Separate the mutex and ringbuf into different cache lines.
- Replace `%` with increment and wrapping when it reaches count capacity.
- Signal after unlocking the mutex.
