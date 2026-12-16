-- Create "agent_briefings" table
CREATE TABLE "agent_briefings" (
  "window_start" timestamptz NOT NULL,
  "window_end" timestamptz NOT NULL,
  "markdown" text NOT NULL,
  "pending" jsonb NOT NULL,
  CONSTRAINT "pk_agent_briefings" PRIMARY KEY ("window_start", "window_end")
);
