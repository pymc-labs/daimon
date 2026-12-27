- **Gemini files arrive without Daimon reading the whole machine.** To look for
  files, Daimon downloaded everything in the agent's environment, often hundreds
  of megabytes, and could run out of memory before it sent any. It now asks for
  the list and fetches one file at a time. When the agent's folder holds more
  than 20,000 files, a reply sends only what is in `outputs/` and says so.
