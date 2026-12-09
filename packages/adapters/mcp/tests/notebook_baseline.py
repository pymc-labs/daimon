"""What the notebook family's calls did before it moved to the owner's rule.

A frozen copy, written once by running `notebook_today.record_today` against commit
1e074a67c's code, with the gate tests' rig. Never edit it to make a test pass.
"""

from typing import Final

from pydantic import JsonValue

BASELINE: Final[dict[str, JsonValue]] = {
    "calls": {
        "gemini/attachment": {
            "posted": [
                {
                    "buttons": ["Approve", "Deny"],
                    "facts": [
                        '```json\n{\n  "name": "posterior.nc",\n  "slug": "q3-forecast"\n}\n```'
                    ],
                    "footer": "Only {requester} can approve. Expires {expires}.",
                    "headline": "🔧 Researcher wants to run create_attachment_upload_url",
                }
            ],
            "reached": [],
            "result": {
                "is_error": True,
                "structured": None,
                "text": [
                    "Output validation error: outputSchema defined but no structured output returned"
                ],
            },
            "stored": [
                {
                    "reference": {
                        "admin": False,
                        "args": {"name": "posterior.nc", "slug": "q3-forecast"},
                        "route": "daimon",
                        "server": "https://mcp.example.com/mcp",
                        "title": None,
                    },
                    "status": "pending",
                    "tool": "create_attachment_upload_url",
                }
            ],
        },
        "gemini/notebook": {
            "posted": [
                {
                    "buttons": ["Approve", "Deny"],
                    "facts": ['```json\n{\n  "slug": "q3-forecast"\n}\n```'],
                    "footer": "Only {requester} can approve. Expires {expires}.",
                    "headline": "🔧 Researcher wants to run create_notebook_upload_url",
                }
            ],
            "reached": [],
            "result": {
                "is_error": True,
                "structured": None,
                "text": [
                    "Output validation error: outputSchema defined but no structured output returned"
                ],
            },
            "stored": [
                {
                    "reference": {
                        "admin": False,
                        "args": {"slug": "q3-forecast"},
                        "route": "daimon",
                        "server": "https://mcp.example.com/mcp",
                        "title": None,
                    },
                    "status": "pending",
                    "tool": "create_notebook_upload_url",
                }
            ],
        },
        "gemini/publish_attachment": {
            "posted": [
                {
                    "buttons": ["Approve", "Deny"],
                    "facts": [
                        '```json\n{\n  "name": "posterior.nc",\n  "slug": "q3-forecast",\n  "what": "attachment"\n}\n```'
                    ],
                    "footer": "Only {requester} can approve. Expires {expires}.",
                    "headline": "🔧 Researcher wants to run publish",
                }
            ],
            "reached": [],
            "result": {
                "is_error": True,
                "structured": None,
                "text": [
                    "Output validation error: outputSchema defined but no structured output returned"
                ],
            },
            "stored": [
                {
                    "reference": {
                        "admin": False,
                        "args": {
                            "name": "posterior.nc",
                            "slug": "q3-forecast",
                            "what": "attachment",
                        },
                        "route": "daimon",
                        "server": "https://mcp.example.com/mcp",
                        "title": None,
                    },
                    "status": "pending",
                    "tool": "publish",
                }
            ],
        },
        "gemini/publish_notebook": {
            "posted": [
                {
                    "buttons": ["Approve", "Deny"],
                    "facts": ['```json\n{\n  "slug": "q3-forecast",\n  "what": "notebook"\n}\n```'],
                    "footer": "Only {requester} can approve. Expires {expires}.",
                    "headline": "🔧 Researcher wants to run publish",
                }
            ],
            "reached": [],
            "result": {
                "is_error": True,
                "structured": None,
                "text": [
                    "Output validation error: outputSchema defined but no structured output returned"
                ],
            },
            "stored": [
                {
                    "reference": {
                        "admin": False,
                        "args": {"slug": "q3-forecast", "what": "notebook"},
                        "route": "daimon",
                        "server": "https://mcp.example.com/mcp",
                        "title": None,
                    },
                    "status": "pending",
                    "tool": "publish",
                }
            ],
        },
        "managed agents chat/attachment": {
            "posted": [],
            "reached": ["create_attachment_upload_url"],
            "result": {
                "is_error": False,
                "structured": {
                    "slug": "<owner>-q3-forecast",
                    "upload_expires_at": "<timestamp>",
                    "upload_url": "<url http://nb:8001>",
                },
                "text": [
                    {
                        "slug": "<owner>-q3-forecast",
                        "upload_expires_at": "<timestamp>",
                        "upload_url": "<url http://nb:8001>",
                    }
                ],
            },
            "stored": [],
        },
        "managed agents chat/notebook": {
            "posted": [],
            "reached": ["create_notebook_upload_url"],
            "result": {
                "is_error": False,
                "structured": {
                    "slug": "<owner>-q3-forecast",
                    "upload_expires_at": "<timestamp>",
                    "upload_url": "<url http://nb:8001>",
                },
                "text": [
                    {
                        "slug": "<owner>-q3-forecast",
                        "upload_expires_at": "<timestamp>",
                        "upload_url": "<url http://nb:8001>",
                    }
                ],
            },
            "stored": [],
        },
        "managed agents chat/publish_attachment": {
            "posted": [],
            "reached": ["publish"],
            "result": {
                "is_error": False,
                "structured": {
                    "slug": "<owner>-q3-forecast",
                    "upload_expires_at": "<timestamp>",
                    "upload_url": "<url http://nb:8001>",
                },
                "text": [
                    {
                        "slug": "<owner>-q3-forecast",
                        "upload_expires_at": "<timestamp>",
                        "upload_url": "<url http://nb:8001>",
                    }
                ],
            },
            "stored": [],
        },
        "managed agents chat/publish_notebook": {
            "posted": [],
            "reached": ["publish"],
            "result": {
                "is_error": False,
                "structured": {
                    "slug": "<owner>-q3-forecast",
                    "upload_expires_at": "<timestamp>",
                    "upload_url": "<url http://nb:8001>",
                },
                "text": [
                    {
                        "slug": "<owner>-q3-forecast",
                        "upload_expires_at": "<timestamp>",
                        "upload_url": "<url http://nb:8001>",
                    }
                ],
            },
            "stored": [],
        },
        "managed agents chat/publish_report": {
            "posted": [],
            "reached": ["publish"],
            "result": {
                "is_error": True,
                "structured": None,
                "text": [
                    "Report publishing isn't set up here yet, so publish_report can't run. Nothing was done. Ask whoever runs Daimon to set it up."
                ],
            },
            "stored": [],
        },
        "no conversation/attachment": {
            "posted": [],
            "reached": ["create_attachment_upload_url"],
            "result": {
                "is_error": False,
                "structured": {
                    "slug": "<owner>-q3-forecast",
                    "upload_expires_at": "<timestamp>",
                    "upload_url": "<url http://nb:8001>",
                },
                "text": [
                    {
                        "slug": "<owner>-q3-forecast",
                        "upload_expires_at": "<timestamp>",
                        "upload_url": "<url http://nb:8001>",
                    }
                ],
            },
            "stored": [],
        },
        "no conversation/notebook": {
            "posted": [],
            "reached": ["create_notebook_upload_url"],
            "result": {
                "is_error": False,
                "structured": {
                    "slug": "<owner>-q3-forecast",
                    "upload_expires_at": "<timestamp>",
                    "upload_url": "<url http://nb:8001>",
                },
                "text": [
                    {
                        "slug": "<owner>-q3-forecast",
                        "upload_expires_at": "<timestamp>",
                        "upload_url": "<url http://nb:8001>",
                    }
                ],
            },
            "stored": [],
        },
        "no conversation/publish_attachment": {
            "posted": [],
            "reached": ["publish"],
            "result": {
                "is_error": False,
                "structured": {
                    "slug": "<owner>-q3-forecast",
                    "upload_expires_at": "<timestamp>",
                    "upload_url": "<url http://nb:8001>",
                },
                "text": [
                    {
                        "slug": "<owner>-q3-forecast",
                        "upload_expires_at": "<timestamp>",
                        "upload_url": "<url http://nb:8001>",
                    }
                ],
            },
            "stored": [],
        },
        "no conversation/publish_notebook": {
            "posted": [],
            "reached": ["publish"],
            "result": {
                "is_error": False,
                "structured": {
                    "slug": "<owner>-q3-forecast",
                    "upload_expires_at": "<timestamp>",
                    "upload_url": "<url http://nb:8001>",
                },
                "text": [
                    {
                        "slug": "<owner>-q3-forecast",
                        "upload_expires_at": "<timestamp>",
                        "upload_url": "<url http://nb:8001>",
                    }
                ],
            },
            "stored": [],
        },
        "no live turn/attachment": {
            "posted": [],
            "reached": ["create_attachment_upload_url"],
            "result": {
                "is_error": False,
                "structured": {
                    "slug": "<owner>-q3-forecast",
                    "upload_expires_at": "<timestamp>",
                    "upload_url": "<url http://nb:8001>",
                },
                "text": [
                    {
                        "slug": "<owner>-q3-forecast",
                        "upload_expires_at": "<timestamp>",
                        "upload_url": "<url http://nb:8001>",
                    }
                ],
            },
            "stored": [],
        },
        "no live turn/notebook": {
            "posted": [],
            "reached": ["create_notebook_upload_url"],
            "result": {
                "is_error": False,
                "structured": {
                    "slug": "<owner>-q3-forecast",
                    "upload_expires_at": "<timestamp>",
                    "upload_url": "<url http://nb:8001>",
                },
                "text": [
                    {
                        "slug": "<owner>-q3-forecast",
                        "upload_expires_at": "<timestamp>",
                        "upload_url": "<url http://nb:8001>",
                    }
                ],
            },
            "stored": [],
        },
        "no live turn/publish_attachment": {
            "posted": [],
            "reached": ["publish"],
            "result": {
                "is_error": False,
                "structured": {
                    "slug": "<owner>-q3-forecast",
                    "upload_expires_at": "<timestamp>",
                    "upload_url": "<url http://nb:8001>",
                },
                "text": [
                    {
                        "slug": "<owner>-q3-forecast",
                        "upload_expires_at": "<timestamp>",
                        "upload_url": "<url http://nb:8001>",
                    }
                ],
            },
            "stored": [],
        },
        "no live turn/publish_notebook": {
            "posted": [],
            "reached": ["publish"],
            "result": {
                "is_error": False,
                "structured": {
                    "slug": "<owner>-q3-forecast",
                    "upload_expires_at": "<timestamp>",
                    "upload_url": "<url http://nb:8001>",
                },
                "text": [
                    {
                        "slug": "<owner>-q3-forecast",
                        "upload_expires_at": "<timestamp>",
                        "upload_url": "<url http://nb:8001>",
                    }
                ],
            },
            "stored": [],
        },
        "nobody watching, openai/attachment": {
            "posted": [],
            "reached": [],
            "result": {
                "is_error": True,
                "structured": None,
                "text": [
                    "Refused: create_attachment_upload_url publishes, which this agent does only after the requester approves it, and nobody is here to approve. Do not retry it in this run."
                ],
            },
            "stored": [],
        },
        "nobody watching, openai/notebook": {
            "posted": [],
            "reached": [],
            "result": {
                "is_error": True,
                "structured": None,
                "text": [
                    "Refused: create_notebook_upload_url publishes, which this agent does only after the requester approves it, and nobody is here to approve. Do not retry it in this run."
                ],
            },
            "stored": [],
        },
        "nobody watching, openai/publish_attachment": {
            "posted": [],
            "reached": [],
            "result": {
                "is_error": True,
                "structured": None,
                "text": [
                    "Refused: publish publishes, which this agent does only after the requester approves it, and nobody is here to approve. Do not retry it in this run."
                ],
            },
            "stored": [],
        },
        "nobody watching, openai/publish_notebook": {
            "posted": [],
            "reached": [],
            "result": {
                "is_error": True,
                "structured": None,
                "text": [
                    "Refused: publish publishes, which this agent does only after the requester approves it, and nobody is here to approve. Do not retry it in this run."
                ],
            },
            "stored": [],
        },
        "openai/attachment": {
            "posted": [
                {
                    "buttons": ["Approve", "Deny"],
                    "facts": [
                        '```json\n{\n  "name": "posterior.nc",\n  "slug": "q3-forecast"\n}\n```'
                    ],
                    "footer": "Only {requester} can approve. Expires {expires}.",
                    "headline": "🔧 Researcher wants to run create_attachment_upload_url",
                }
            ],
            "reached": [],
            "result": {
                "is_error": True,
                "structured": None,
                "text": [
                    "Output validation error: outputSchema defined but no structured output returned"
                ],
            },
            "stored": [
                {
                    "reference": {
                        "admin": False,
                        "args": {"name": "posterior.nc", "slug": "q3-forecast"},
                        "route": "daimon",
                        "server": "https://mcp.example.com/mcp",
                        "title": None,
                    },
                    "status": "pending",
                    "tool": "create_attachment_upload_url",
                }
            ],
        },
        "openai/notebook": {
            "posted": [
                {
                    "buttons": ["Approve", "Deny"],
                    "facts": ['```json\n{\n  "slug": "q3-forecast"\n}\n```'],
                    "footer": "Only {requester} can approve. Expires {expires}.",
                    "headline": "🔧 Researcher wants to run create_notebook_upload_url",
                }
            ],
            "reached": [],
            "result": {
                "is_error": True,
                "structured": None,
                "text": [
                    "Output validation error: outputSchema defined but no structured output returned"
                ],
            },
            "stored": [
                {
                    "reference": {
                        "admin": False,
                        "args": {"slug": "q3-forecast"},
                        "route": "daimon",
                        "server": "https://mcp.example.com/mcp",
                        "title": None,
                    },
                    "status": "pending",
                    "tool": "create_notebook_upload_url",
                }
            ],
        },
        "openai/publish_attachment": {
            "posted": [
                {
                    "buttons": ["Approve", "Deny"],
                    "facts": [
                        '```json\n{\n  "name": "posterior.nc",\n  "slug": "q3-forecast",\n  "what": "attachment"\n}\n```'
                    ],
                    "footer": "Only {requester} can approve. Expires {expires}.",
                    "headline": "🔧 Researcher wants to run publish",
                }
            ],
            "reached": [],
            "result": {
                "is_error": True,
                "structured": None,
                "text": [
                    "Output validation error: outputSchema defined but no structured output returned"
                ],
            },
            "stored": [
                {
                    "reference": {
                        "admin": False,
                        "args": {
                            "name": "posterior.nc",
                            "slug": "q3-forecast",
                            "what": "attachment",
                        },
                        "route": "daimon",
                        "server": "https://mcp.example.com/mcp",
                        "title": None,
                    },
                    "status": "pending",
                    "tool": "publish",
                }
            ],
        },
        "openai/publish_notebook": {
            "posted": [
                {
                    "buttons": ["Approve", "Deny"],
                    "facts": ['```json\n{\n  "slug": "q3-forecast",\n  "what": "notebook"\n}\n```'],
                    "footer": "Only {requester} can approve. Expires {expires}.",
                    "headline": "🔧 Researcher wants to run publish",
                }
            ],
            "reached": [],
            "result": {
                "is_error": True,
                "structured": None,
                "text": [
                    "Output validation error: outputSchema defined but no structured output returned"
                ],
            },
            "stored": [
                {
                    "reference": {
                        "admin": False,
                        "args": {"slug": "q3-forecast", "what": "notebook"},
                        "route": "daimon",
                        "server": "https://mcp.example.com/mcp",
                        "title": None,
                    },
                    "status": "pending",
                    "tool": "publish",
                }
            ],
        },
        "openai/publish_report": {
            "posted": [
                {
                    "buttons": ["Approve", "Deny"],
                    "facts": [
                        '```json\n{\n  "cap_usd": 1.0,\n  "recipients": [\n    {\n      "name": "Ana",\n      "label": "ana"\n    }\n  ],\n  "slug": "q3",\n  "title": "Q3",\n  "what": "report"\n}\n```'
                    ],
                    "footer": "Only {requester} can approve. Expires {expires}.",
                    "headline": "🔧 Researcher wants to run publish",
                }
            ],
            "reached": [],
            "result": {
                "is_error": True,
                "structured": None,
                "text": [
                    "Output validation error: outputSchema defined but no structured output returned"
                ],
            },
            "stored": [
                {
                    "reference": {
                        "admin": False,
                        "args": {
                            "cap_usd": 1.0,
                            "recipients": [{"label": "ana", "name": "Ana"}],
                            "slug": "q3",
                            "title": "Q3",
                            "what": "report",
                        },
                        "route": "daimon",
                        "server": "https://mcp.example.com/mcp",
                        "title": None,
                    },
                    "status": "pending",
                    "tool": "publish",
                }
            ],
        },
        "openai/revert_agent": {
            "posted": [
                {
                    "buttons": ["Approve", "Deny"],
                    "facts": [
                        '```json\n{\n  "agent_id": "327d7776-0205-5e02-bf7e-59f14384e209",\n  "version": 1\n}\n```'
                    ],
                    "footer": "Only {requester} can approve. Expires {expires}.",
                    "headline": "🔧 Researcher wants to run revert_agent",
                }
            ],
            "reached": [],
            "result": {
                "is_error": True,
                "structured": None,
                "text": [
                    "Output validation error: outputSchema defined but no structured output returned"
                ],
            },
            "stored": [
                {
                    "reference": {
                        "admin": False,
                        "args": {"agent_id": "<id>", "origin_context_id": "<id>", "version": 1},
                        "route": "daimon",
                        "server": "https://mcp.example.com/mcp",
                        "title": None,
                    },
                    "status": "pending",
                    "tool": "revert_agent",
                }
            ],
        },
        "own client/attachment": {
            "posted": [],
            "reached": ["create_attachment_upload_url"],
            "result": {
                "is_error": False,
                "structured": {
                    "slug": "<owner>-q3-forecast",
                    "upload_expires_at": "<timestamp>",
                    "upload_url": "<url http://nb:8001>",
                },
                "text": [
                    {
                        "slug": "<owner>-q3-forecast",
                        "upload_expires_at": "<timestamp>",
                        "upload_url": "<url http://nb:8001>",
                    }
                ],
            },
            "stored": [],
        },
        "own client/notebook": {
            "posted": [],
            "reached": ["create_notebook_upload_url"],
            "result": {
                "is_error": False,
                "structured": {
                    "slug": "<owner>-q3-forecast",
                    "upload_expires_at": "<timestamp>",
                    "upload_url": "<url http://nb:8001>",
                },
                "text": [
                    {
                        "slug": "<owner>-q3-forecast",
                        "upload_expires_at": "<timestamp>",
                        "upload_url": "<url http://nb:8001>",
                    }
                ],
            },
            "stored": [],
        },
        "own client/publish_attachment": {
            "posted": [],
            "reached": ["publish"],
            "result": {
                "is_error": False,
                "structured": {
                    "slug": "<owner>-q3-forecast",
                    "upload_expires_at": "<timestamp>",
                    "upload_url": "<url http://nb:8001>",
                },
                "text": [
                    {
                        "slug": "<owner>-q3-forecast",
                        "upload_expires_at": "<timestamp>",
                        "upload_url": "<url http://nb:8001>",
                    }
                ],
            },
            "stored": [],
        },
        "own client/publish_notebook": {
            "posted": [],
            "reached": ["publish"],
            "result": {
                "is_error": False,
                "structured": {
                    "slug": "<owner>-q3-forecast",
                    "upload_expires_at": "<timestamp>",
                    "upload_url": "<url http://nb:8001>",
                },
                "text": [
                    {
                        "slug": "<owner>-q3-forecast",
                        "upload_expires_at": "<timestamp>",
                        "upload_url": "<url http://nb:8001>",
                    }
                ],
            },
            "stored": [],
        },
        "routine/attachment": {
            "posted": [],
            "reached": ["create_attachment_upload_url"],
            "result": {
                "is_error": False,
                "structured": {
                    "slug": "<owner>-q3-forecast",
                    "upload_expires_at": "<timestamp>",
                    "upload_url": "<url http://nb:8001>",
                },
                "text": [
                    {
                        "slug": "<owner>-q3-forecast",
                        "upload_expires_at": "<timestamp>",
                        "upload_url": "<url http://nb:8001>",
                    }
                ],
            },
            "stored": [],
        },
        "routine/notebook": {
            "posted": [],
            "reached": ["create_notebook_upload_url"],
            "result": {
                "is_error": False,
                "structured": {
                    "slug": "<owner>-q3-forecast",
                    "upload_expires_at": "<timestamp>",
                    "upload_url": "<url http://nb:8001>",
                },
                "text": [
                    {
                        "slug": "<owner>-q3-forecast",
                        "upload_expires_at": "<timestamp>",
                        "upload_url": "<url http://nb:8001>",
                    }
                ],
            },
            "stored": [],
        },
        "routine/publish_attachment": {
            "posted": [],
            "reached": ["publish"],
            "result": {
                "is_error": False,
                "structured": {
                    "slug": "<owner>-q3-forecast",
                    "upload_expires_at": "<timestamp>",
                    "upload_url": "<url http://nb:8001>",
                },
                "text": [
                    {
                        "slug": "<owner>-q3-forecast",
                        "upload_expires_at": "<timestamp>",
                        "upload_url": "<url http://nb:8001>",
                    }
                ],
            },
            "stored": [],
        },
        "routine/publish_notebook": {
            "posted": [],
            "reached": ["publish"],
            "result": {
                "is_error": False,
                "structured": {
                    "slug": "<owner>-q3-forecast",
                    "upload_expires_at": "<timestamp>",
                    "upload_url": "<url http://nb:8001>",
                },
                "text": [
                    {
                        "slug": "<owner>-q3-forecast",
                        "upload_expires_at": "<timestamp>",
                        "upload_url": "<url http://nb:8001>",
                    }
                ],
            },
            "stored": [],
        },
        "self-hosted harness/attachment": {
            "posted": [],
            "reached": ["create_attachment_upload_url"],
            "result": {
                "is_error": False,
                "structured": {
                    "slug": "<owner>-q3-forecast",
                    "upload_expires_at": "<timestamp>",
                    "upload_url": "<url http://nb:8001>",
                },
                "text": [
                    {
                        "slug": "<owner>-q3-forecast",
                        "upload_expires_at": "<timestamp>",
                        "upload_url": "<url http://nb:8001>",
                    }
                ],
            },
            "stored": [],
        },
        "self-hosted harness/notebook": {
            "posted": [],
            "reached": ["create_notebook_upload_url"],
            "result": {
                "is_error": False,
                "structured": {
                    "slug": "<owner>-q3-forecast",
                    "upload_expires_at": "<timestamp>",
                    "upload_url": "<url http://nb:8001>",
                },
                "text": [
                    {
                        "slug": "<owner>-q3-forecast",
                        "upload_expires_at": "<timestamp>",
                        "upload_url": "<url http://nb:8001>",
                    }
                ],
            },
            "stored": [],
        },
        "self-hosted harness/publish_attachment": {
            "posted": [],
            "reached": ["publish"],
            "result": {
                "is_error": False,
                "structured": {
                    "slug": "<owner>-q3-forecast",
                    "upload_expires_at": "<timestamp>",
                    "upload_url": "<url http://nb:8001>",
                },
                "text": [
                    {
                        "slug": "<owner>-q3-forecast",
                        "upload_expires_at": "<timestamp>",
                        "upload_url": "<url http://nb:8001>",
                    }
                ],
            },
            "stored": [],
        },
        "self-hosted harness/publish_notebook": {
            "posted": [],
            "reached": ["publish"],
            "result": {
                "is_error": False,
                "structured": {
                    "slug": "<owner>-q3-forecast",
                    "upload_expires_at": "<timestamp>",
                    "upload_url": "<url http://nb:8001>",
                },
                "text": [
                    {
                        "slug": "<owner>-q3-forecast",
                        "upload_expires_at": "<timestamp>",
                        "upload_url": "<url http://nb:8001>",
                    }
                ],
            },
            "stored": [],
        },
    },
    "schemas": {
        "create_attachment_upload_url": {
            "output": {"additionalProperties": {"type": "string"}, "type": "object"},
            "parameters": {
                "additionalProperties": False,
                "properties": {
                    "name": {"type": "string"},
                    "origin_context_id": {
                        "anyOf": [{"type": "string"}, {"type": "null"}],
                        "default": None,
                    },
                    "slug": {"type": "string"},
                },
                "required": ["slug", "name"],
                "type": "object",
            },
        },
        "create_notebook_upload_url": {
            "output": {"additionalProperties": {"type": "string"}, "type": "object"},
            "parameters": {
                "additionalProperties": False,
                "properties": {
                    "editable": {"default": False, "type": "boolean"},
                    "origin_context_id": {
                        "anyOf": [{"type": "string"}, {"type": "null"}],
                        "default": None,
                    },
                    "permanent": {"default": False, "type": "boolean"},
                    "slug": {"anyOf": [{"type": "string"}, {"type": "null"}], "default": None},
                    "ttl_days": {"anyOf": [{"type": "integer"}, {"type": "null"}], "default": None},
                },
                "type": "object",
            },
        },
        "publish": {
            "output": {"additionalProperties": True, "type": "object"},
            "parameters": {
                "$defs": {
                    "Recipient": {
                        "description": "One named recipient of a published report; the host mints one link each.",
                        "properties": {"label": {"type": "string"}, "name": {"type": "string"}},
                        "required": ["name", "label"],
                        "type": "object",
                    }
                },
                "additionalProperties": False,
                "properties": {
                    "agent": {
                        "anyOf": [{"type": "string"}, {"type": "null"}],
                        "default": None,
                        "description": "Report: which agent answers readers' questions. Default: the team's default agent.",
                    },
                    "cap_usd": {
                        "anyOf": [{"type": "number"}, {"type": "null"}],
                        "default": None,
                        "description": "Report, required: the most reader questions may spend, in US dollars.",
                    },
                    "editable": {
                        "default": False,
                        "description": "Notebook: serve the editor instead of the read-only app. Only when the person asked to edit it; anyone holding the link can run code there.",
                        "type": "boolean",
                    },
                    "keep_days": {
                        "anyOf": [{"type": "integer"}, {"type": "null"}],
                        "default": None,
                        "description": "Notebook: days to keep, 1 to 365.",
                    },
                    "name": {
                        "anyOf": [{"type": "string"}, {"type": "null"}],
                        "default": None,
                        "description": "Attachment: the file name.",
                    },
                    "origin_context_id": {
                        "anyOf": [{"type": "string"}, {"type": "null"}],
                        "default": None,
                        "description": "This reply's origin_context_id.",
                    },
                    "permanent": {
                        "default": False,
                        "description": "Notebook: keep until removed.",
                        "type": "boolean",
                    },
                    "recipients": {
                        "anyOf": [
                            {"items": {"$ref": "#/$defs/Recipient"}, "type": "array"},
                            {"type": "null"},
                        ],
                        "default": None,
                        "description": "Report readers: name and label each.",
                    },
                    "slug": {
                        "description": "Short name that goes in the link; reuse it to replace what is there.",
                        "type": "string",
                    },
                    "title": {
                        "anyOf": [{"type": "string"}, {"type": "null"}],
                        "default": None,
                        "description": "Title (report).",
                    },
                    "what": {
                        "description": "What to publish.",
                        "enum": ["report", "notebook", "attachment"],
                        "type": "string",
                    },
                },
                "required": ["what", "slug"],
                "type": "object",
            },
        },
        "revert_agent": {
            "output": {
                "properties": {
                    "agent_id": {"type": "string"},
                    "reverted_to": {"type": "integer"},
                    "version": {"type": "integer"},
                    "web_url": {"anyOf": [{"type": "string"}, {"type": "null"}], "default": None},
                },
                "required": ["agent_id", "reverted_to", "version"],
                "type": "object",
            },
            "parameters": {
                "additionalProperties": False,
                "properties": {
                    "agent_id": {"type": "string"},
                    "origin_context_id": {"type": "string"},
                    "version": {"type": "integer"},
                },
                "required": ["agent_id", "version", "origin_context_id"],
                "type": "object",
            },
        },
    },
    "session": {
        "hash": "b589039c1d65446c",
        "paused": ["create_notebook_upload_url", "create_attachment_upload_url", "publish"],
    },
}
