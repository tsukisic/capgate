import requests from "./fixtures/requests.json";
import detail from "./fixtures/detail.json";
import capabilities from "./fixtures/capabilities.json";
import type { RequestList, RequestDetail, Capabilities } from "./index";
// PostgreSQL integration tests verify these fixtures against HTTP responses.
requests satisfies RequestList;
detail satisfies RequestDetail;
capabilities satisfies Capabilities;
