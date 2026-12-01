CREATE DATABASE IF NOT EXISTS synerise;

-- served view for the mini_event served layer
CREATE OR REPLACE VIEW synerise.mini_event_served
AS
SELECT
    E.CustomerAccountSyneriseId,
    E.EventDateTime,
    COALESCE(E.IpAddress, 'unknown') AS IpAddress,
    CAST(E.businessProfileId AS INT) AS BusinessProfileId,
    E.time AS SourceTime
FROM
    synerise.mini_event AS E
LEFT JOIN dim.customer AS C ON C.id = E.CustomerAccountSyneriseId
WHERE
    E.Action = 'client.add';
