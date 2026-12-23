use reqwest::{
    StatusCode,
    header::{HeaderMap, HeaderName, HeaderValue},
};
use reqwest_middleware::{ClientBuilder, ClientWithMiddleware};
use reqwest_retry::{RetryTransientMiddleware, policies::ExponentialBackoff};

use super::super::bindings::v1::supabase::wrappers::http::{
    Headers as GuestHeaders, HttpError as GuestHttpError,
};
use super::FdwHost;

// convert guest headers to HeaderMap
fn guest_to_header_map(headers: &GuestHeaders) -> Result<HeaderMap, GuestHttpError> {
    let mut header_map = HeaderMap::new();
    for (hdr, value) in headers {
        let name = HeaderName::from_bytes(hdr.as_bytes())
            .map_err(|e| format!("invalid header name `{hdr}`: {e}"))?;
        let val = HeaderValue::from_str(value)
            .map_err(|e| format!("invalid header value for `{hdr}`: {e}"))?;
        header_map.insert(name, val);
    }
    Ok(header_map)
}

// convert HeaderMap to guest headers
fn header_map_to_guest(headers: &HeaderMap) -> GuestHeaders {
    headers
        .iter()
        .map(|(key, value)| {
            (
                key.as_str().to_owned(),
                value.to_str().unwrap_or_default().to_owned(),
            )
        })
        .collect()
}

// create http request client with backoff retry
fn create_client(headers: &GuestHeaders) -> Result<ClientWithMiddleware, GuestHttpError> {
    let headers = guest_to_header_map(headers)?;
    let client = reqwest::Client::builder()
        .default_headers(headers)
        .gzip(true)
        .build()
        .map_err(|e| e.to_string())?;
    let retry_policy = ExponentialBackoff::builder().build_with_max_retries(3);
    Ok(ClientBuilder::new(client)
        .with(RetryTransientMiddleware::new_with_policy(retry_policy))
        .build())
}

// raise error for http status code
fn error_for_status(status_code: u16, url: &str) -> Result<(), GuestHttpError> {
    let status = StatusCode::from_u16(status_code).map_err(|e| e.to_string())?;
    if status.is_client_error() || status.is_server_error() {
        Err(format!("HTTP status error ({status}) for url ({url})"))
    } else {
        Ok(())
    }
}

const _: () = {
    use super::super::bindings::v1::supabase::wrappers::http;

    impl FdwHost {
        // make a http request
        fn http_request(&mut self, req: http::Request) -> http::HttpResult {
            let client = create_client(&req.headers)?;
            let resp = self
                .rt
                .block_on(
                    match req.method {
                        http::Method::Get => client.get(req.url),
                        http::Method::Post => client.post(req.url),
                        http::Method::Put => client.put(req.url),
                        http::Method::Patch => client.patch(req.url),
                        http::Method::Delete => client.delete(req.url),
                    }
                    .body(req.body)
                    .send(),
                )
                .map_err(|e| e.to_string())?;

            let url = resp.url().to_string();
            let status_code = resp.status().as_u16();
            let headers = header_map_to_guest(resp.headers());
            let body = self.rt.block_on(resp.text()).map_err(|e| e.to_string())?;
            Ok(http::Response {
                url,
                status_code,
                headers,
                body,
            })
        }
    }

    impl http::Host for FdwHost {
        fn get(&mut self, req: http::Request) -> http::HttpResult {
            self.http_request(req)
        }

        fn post(&mut self, req: http::Request) -> http::HttpResult {
            self.http_request(req)
        }

        fn put(&mut self, req: http::Request) -> http::HttpResult {
            self.http_request(req)
        }

        fn patch(&mut self, req: http::Request) -> http::HttpResult {
            self.http_request(req)
        }

        fn delete(&mut self, req: http::Request) -> http::HttpResult {
            self.http_request(req)
        }

        fn error_for_status(&mut self, resp: http::Response) -> Result<(), http::HttpError> {
            error_for_status(resp.status_code, &resp.url)
        }
    }
};

const _: () = {
    use super::super::bindings::v1::supabase::wrappers::http as http_v1;
    use super::super::bindings::v2::supabase::wrappers::http;

    impl From<http::Method> for http_v1::Method {
        fn from(m: http::Method) -> Self {
            match m {
                http::Method::Get => http_v1::Method::Get,
                http::Method::Post => http_v1::Method::Post,
                http::Method::Put => http_v1::Method::Put,
                http::Method::Patch => http_v1::Method::Patch,
                http::Method::Delete => http_v1::Method::Delete,
            }
        }
    }

    impl From<http::Request> for http_v1::Request {
        fn from(r: http::Request) -> Self {
            Self {
                method: r.method.into(),
                url: r.url,
                headers: r.headers,
                body: r.body,
            }
        }
    }

    impl From<http_v1::Response> for http::Response {
        fn from(r: http_v1::Response) -> Self {
            Self {
                url: r.url,
                status_code: r.status_code,
                headers: r.headers,
                body: r.body,
            }
        }
    }

    impl http::Host for FdwHost {
        fn get(&mut self, req: http::Request) -> http::HttpResult {
            self.http_request(req.into()).map(|r| r.into())
        }

        fn post(&mut self, req: http::Request) -> http::HttpResult {
            self.http_request(req.into()).map(|r| r.into())
        }

        fn put(&mut self, req: http::Request) -> http::HttpResult {
            self.http_request(req.into()).map(|r| r.into())
        }

        fn patch(&mut self, req: http::Request) -> http::HttpResult {
            self.http_request(req.into()).map(|r| r.into())
        }

        fn delete(&mut self, req: http::Request) -> http::HttpResult {
            self.http_request(req.into()).map(|r| r.into())
        }

        fn error_for_status(&mut self, resp: http::Response) -> Result<(), http::HttpError> {
            error_for_status(resp.status_code, &resp.url)
        }
    }
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_guest_to_header_map_valid_headers() {
        let headers = vec![
            ("content-type".to_string(), "application/json".to_string()),
            ("Authorization".to_string(), "Bearer tok123".to_string()),
        ];

        let map = guest_to_header_map(&headers).expect("valid headers should succeed");
        assert_eq!(map.get("content-type").unwrap(), "application/json");
        assert_eq!(map.get("authorization").unwrap(), "Bearer tok123");
    }

    #[test]
    fn test_guest_to_header_map_invalid_header_name() {
        let headers = vec![("invalid header".to_string(), "value".to_string())];

        let err = guest_to_header_map(&headers).unwrap_err();
        assert!(
            err.contains("invalid header name `invalid header`"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_guest_to_header_map_invalid_header_value_does_not_leak_secret() {
        let headers = vec![(
            "authorization".to_string(),
            "Bearer super_secret_token\n".to_string(),
        )];

        let err = guest_to_header_map(&headers).unwrap_err();
        assert!(
            err.contains("invalid header value for `authorization`"),
            "unexpected error: {err}"
        );
        assert!(
            !err.contains("super_secret_token"),
            "error leaked secret value: {err}"
        );
    }
}
