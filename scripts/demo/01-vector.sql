-- The demo stack's database: pgvector installed when it is first made, as an operator installs
-- it. The migrations never install it; their last step adds the embeddings' column where it is.
CREATE EXTENSION IF NOT EXISTS vector;
