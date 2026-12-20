- **Self-hosted agents get Daimon's page fetch, memory and step rules.** A
  self-hosted reply opens web pages through Daimon's `web_fetch` under the
  place's Open web pages setting, as OpenAI and Gemini replies do. A routine
  whose sandbox opt-in allows built-ins may use memory and pages with nobody in
  the conversation, and a workflow step's tool rules refuse a self-hosted
  step's calls as they refuse a provider step's.
