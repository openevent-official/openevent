# OpenEvent API

[中文版](API_cn.md)

OpenEvent exposes gRPC services through the shared protobuf schema:

- Business protocol definition:
  [`openevent-sdk/proto/openevent/sdk/proto/openevent.proto`](https://github.com/openevent-official/openevent-sdk/blob/fd4dd7062786129d3fa72e95e9dcf10163972ad0/proto/openevent/sdk/proto/openevent.proto)
- Admin protocol definition:
  [`openevent-sdk/proto/openevent/sdk/proto/admin.proto`](https://github.com/openevent-official/openevent-sdk/blob/fd4dd7062786129d3fa72e95e9dcf10163972ad0/proto/openevent/sdk/proto/admin.proto)
- API behavior and error semantics:
  [`openevent-sdk/docs/API.md`](https://github.com/openevent-official/openevent-sdk/blob/fd4dd7062786129d3fa72e95e9dcf10163972ad0/docs/API.md)
- System-message protocol for global initialization, Channel initialization, and membership changes:
  [`openevent-sdk/docs/SYSTEM_PROTOCOL.md`](https://github.com/openevent-official/openevent-sdk/blob/fd4dd7062786129d3fa72e95e9dcf10163972ad0/docs/SYSTEM_PROTOCOL.md)

The API contract covers:

- `EventService`: status query, UUID allocation and committed-sequence lookup, message publishing, batch fetch, and
  subscription.
- `ObjectStorageService`: immutable object writes, metadata queries, and partial reads.
- `ChannelService`: channel creation, query, listing, and member management.
- `AdminService`: token management and administrative queries over all messages.

Client applications should depend on the protobuf schema and documented gRPC
status codes, not server implementation details.
