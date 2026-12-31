CREATE TABLE auth_observations (
 event_id TEXT PRIMARY KEY NOT NULL REFERENCES domain_events(event_id),
 event_type TEXT NOT NULL CHECK(event_type IN ('UserRegistered','LoginSucceeded','LoginFailed')),
 user_id TEXT,
 attempt_id TEXT,
 occurred_at TEXT NOT NULL,
 outcome TEXT NOT NULL CHECK(outcome IN ('REGISTERED','SUCCEEDED','FAILED')),
 CHECK((event_type='UserRegistered' AND outcome='REGISTERED' AND user_id IS NOT NULL AND attempt_id IS NULL)
 OR (event_type='LoginSucceeded' AND outcome='SUCCEEDED' AND user_id IS NOT NULL AND attempt_id IS NULL)
 OR (event_type='LoginFailed' AND outcome='FAILED' AND user_id IS NULL AND attempt_id IS NOT NULL))
);
CREATE INDEX auth_observations_user ON auth_observations(user_id);
CREATE INDEX auth_observations_type_time ON auth_observations(event_type,occurred_at);
