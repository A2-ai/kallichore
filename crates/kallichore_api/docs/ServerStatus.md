# ServerStatus

## Properties
Name | Type | Description | Notes
------------ | ------------- | ------------- | -------------
**sessions** | **i32** |  | [optional] [default to None]
**active** | **i32** |  | [optional] [default to None]
**busy** | **bool** |  | [optional] [default to None]
**idle_seconds** | **i32** | The number of seconds all sessions have been idle, or 0 if any session is busy | [optional] [default to None]
**busy_seconds** | **i32** | The number of seconds any session has been busy, or 0 if all sessions are idle | [optional] [default to None]
**uptime_seconds** | **i32** | The number of seconds the server has been running | [optional] [default to None]
**version** | **String** | The version of the server | 
**process_id** | **i32** | The server's operating system process identifier | [optional] [default to None]
**started** | [**chrono::DateTime::<chrono::Utc>**](DateTime.md) | An ISO 8601 timestamp of when the server was started | [optional] [default to None]
**server_id** | **String** | A unique identifier generated when the server starts. Clients can compare this against a previously observed value to detect that they are talking to a different server instance (e.g. one that was restarted), and therefore that any persisted bearer token may be stale. | [optional] [default to None]
**mcp** | [***models::McpStatus**](mcpStatus.md) |  | [optional] [default to None]

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


