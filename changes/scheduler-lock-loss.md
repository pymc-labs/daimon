- **The scheduler exits if it loses its database session.** A replacement
  scheduler must acquire the lock before it can dispatch routines or send
  receiver erasure requests.
