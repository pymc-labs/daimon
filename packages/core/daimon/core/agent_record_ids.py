"""Id markers for agent and environment definitions kept in Daimon's rows."""

SELF_HOSTED_ID_PREFIXES = ("sh_agent_", "sh_env_")
DAIMON_ID_PREFIXES = (*SELF_HOSTED_ID_PREFIXES, "dm_agent_", "dm_env_")

__all__ = ["DAIMON_ID_PREFIXES", "SELF_HOSTED_ID_PREFIXES"]
