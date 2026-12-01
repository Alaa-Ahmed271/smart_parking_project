# NiFi ETL (Team 2)

## Responsibility
Consume raw parking events from Kafka, clean and type-convert them, and publish the clean events to Kafka.

## Flow
`parking.raw` -> ConsumeKafka -> UpdateRecord -> QueryRecord -> PublishKafka -> `parking.clean`

Flow definition: `parking_etl_flow.json` (NiFi 2.13.0).

## Kafka
- Bootstrap server (inside Docker): `kafka:19092`
- Source topic: `parking.raw`
- Target topic: `parking.clean`
- Consumer group: `nifi-parking-etl` (auto.offset.reset = earliest)

## Output format (one JSON object per message)
| Field | Type | Notes |
|---|---|---|
| Timestamp | string | ISO-8601 UTC with milliseconds, e.g. `2021-01-02T06:39:16.756Z` |
| Parking_Spot_ID | integer | must be > 0 |
| Parking_Lot_Section | string | trimmed, not empty |
| Occupancy_Status | string | `Occupied` or `Vacant` |
| Parking_Duration | integer | must be >= 0 |
| Entry_Time | integer | 0-23 |
| Exit_Time | integer | 0-23 (may be lower than Entry_Time for overnight parking) |

`(Parking_Lot_Section, Parking_Spot_ID)` is the composite identifier.

## Cleaning rules
- Records with empty Timestamp or Parking_Lot_Section are dropped.
- Records with Occupancy_Status other than Occupied/Vacant (case-insensitive) are dropped.
- Records with Parking_Spot_ID <= 0, negative Parking_Duration, or Entry_Time/Exit_Time outside 0-23 are dropped.
- Exit_Time < Entry_Time is valid (overnight parking) and is not rejected.
- Timestamps are truncated (not rounded) to milliseconds.

## Failed records
Records that fail processing (for example a non-numeric value such as `abc` in a numeric field) are routed through the failure relationships to a Funnel and saved by PutFile to `/tmp/nifi-failures` inside the NiFi container. No separate Kafka dead-letter topic is used.

View them with:
```powershell
docker exec nifi ls /tmp/nifi-failures
docker exec nifi sh -c "cat /tmp/nifi-failures/*"
```
