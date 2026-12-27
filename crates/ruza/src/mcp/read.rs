//! Resources and prompts are returned strictly as untrusted data; callers explicitly decide whether and how to include them in model input.
use super::*;
use rmcp::model::{
    GetPromptRequestParams, GetPromptResult, PaginatedRequestParams, Prompt,
    ReadResourceRequestParams, ReadResourceResult, Resource,
};

/// Host-authorized read-only scope. Limits apply to both catalog scanning and returned content; prompts are never auto-executed.
#[derive(Clone, Debug)]
pub struct McpReadPolicy {
    pub allowed_resources: Vec<String>,
    pub allowed_prompts: Vec<String>,
    pub max_pages: usize,
    pub max_items: usize,
    /// Serialized JSON byte cap; includes base64-encoded blobs and metadata.
    pub max_bytes: usize,
}

impl Default for McpReadPolicy {
    fn default() -> Self {
        Self {
            allowed_resources: vec![],
            allowed_prompts: vec![],
            max_pages: 16,
            max_items: 1024,
            max_bytes: 1024 * 1024,
        }
    }
}

impl McpReadPolicy {
    fn validate(&self) -> Result<()> {
        if self.max_pages == 0
            || self.max_pages > 128
            || self.max_items == 0
            || self.max_items > 10000
            || self.max_bytes == 0
            || self.max_bytes > 16 * 1024 * 1024
        {
            return Err(Error::Invalid(
                "invalid MCP read limits: pages 1..128, items 1..10000, bytes 1..16 MiB".into(),
            ));
        }
        Ok(())
    }
    fn check_size(&self, value: &impl serde::Serialize) -> Result<usize> {
        // Check via a bounded counting writer to avoid allocating a full response copy just for size validation.
        struct Counter {
            used: usize,
            max: usize,
        }
        impl std::io::Write for Counter {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.used = self.used.saturating_add(bytes.len());
                if self.used > self.max {
                    return Err(std::io::Error::other("MCP response exceeds byte limit"));
                }
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut counter = Counter {
            used: 0,
            max: self.max_bytes,
        };
        serde_json::to_writer(&mut counter, value)
            .map_err(|_| Error::Invalid("MCP response exceeds byte limit".into()))?;
        Ok(counter.used)
    }
}

impl McpConnection {
    /// Paginates authorized resources; returns metadata without reading content.
    pub async fn list_resources(&self, policy: &McpReadPolicy) -> Result<Vec<Resource>> {
        policy.validate()?;
        let operation = async {
            let mut cursor = None;
            let mut cursors = HashSet::new();
            let mut output = Vec::new();
            let mut count = 0usize;
            let mut bytes = 0usize;
            for _ in 0..policy.max_pages {
                let page = self
                    .service
                    .list_resources(Some(PaginatedRequestParams::default().with_cursor(cursor)))
                    .await
                    .map_err(|_| Error::Internal("failed to read MCP resource catalog".into()))?;
                bytes = bytes.saturating_add(policy.check_size(&page)?);
                count = count.saturating_add(page.resources.len());
                if bytes > policy.max_bytes || count > policy.max_items {
                    return Err(Error::Invalid("MCP resource catalog exceeds limit".into()));
                }
                output.extend(
                    page.resources
                        .into_iter()
                        .filter(|item| policy.allowed_resources.contains(&item.uri)),
                );
                cursor = page.next_cursor;
                let Some(next) = &cursor else {
                    return Ok(output);
                };
                if next.len() > 4096 || !cursors.insert(next.clone()) {
                    return Err(Error::Invalid(
                        "invalid or duplicate MCP pagination cursor".into(),
                    ));
                }
            }
            Err(Error::Invalid(
                "MCP resource catalog exceeds page limit".into(),
            ))
        };
        tokio::time::timeout(self.timeout, operation)
            .await
            .map_err(|_| Error::Internal("MCP resource catalog read timed out".into()))?
    }

    /// Reads only URIs explicitly authorized by the host; never follows links in content or mutates agent instructions.
    pub async fn read_resource(
        &self,
        uri: &str,
        policy: &McpReadPolicy,
    ) -> Result<ReadResourceResult> {
        policy.validate()?;
        if !policy.allowed_resources.iter().any(|item| item == uri) {
            return Err(Error::Invalid(
                "MCP resource is not in read allowlist".into(),
            ));
        }
        let result = tokio::time::timeout(
            self.timeout,
            self.service
                .read_resource(ReadResourceRequestParams::new(uri)),
        )
        .await
        .map_err(|_| Error::Internal("MCP resource read timed out".into()))?
        .map_err(|_| Error::Internal("MCP resource read failed".into()))?;
        policy.check_size(&result)?;
        if result.contents.len() > policy.max_items {
            return Err(Error::Invalid(
                "MCP resource content exceeds item limit".into(),
            ));
        }
        Ok(result)
    }

    /// Paginates authorized prompts; never auto-installs or executes remote messages.
    pub async fn list_prompts(&self, policy: &McpReadPolicy) -> Result<Vec<Prompt>> {
        policy.validate()?;
        let operation = async {
            let mut cursor = None;
            let mut cursors = HashSet::new();
            let mut output = Vec::new();
            let mut count = 0usize;
            let mut bytes = 0usize;
            for _ in 0..policy.max_pages {
                let page = self
                    .service
                    .list_prompts(Some(PaginatedRequestParams::default().with_cursor(cursor)))
                    .await
                    .map_err(|_| Error::Internal("failed to read MCP prompt catalog".into()))?;
                bytes = bytes.saturating_add(policy.check_size(&page)?);
                count = count.saturating_add(page.prompts.len());
                if bytes > policy.max_bytes || count > policy.max_items {
                    return Err(Error::Invalid("MCP prompt catalog exceeds limit".into()));
                }
                output.extend(
                    page.prompts
                        .into_iter()
                        .filter(|item| policy.allowed_prompts.contains(&item.name)),
                );
                cursor = page.next_cursor;
                let Some(next) = &cursor else {
                    return Ok(output);
                };
                if next.len() > 4096 || !cursors.insert(next.clone()) {
                    return Err(Error::Invalid(
                        "invalid or duplicate MCP pagination cursor".into(),
                    ));
                }
            }
            Err(Error::Invalid(
                "MCP prompt catalog exceeds page limit".into(),
            ))
        };
        tokio::time::timeout(self.timeout, operation)
            .await
            .map_err(|_| Error::Internal("MCP prompt catalog read timed out".into()))?
    }

    /// Fetches raw message data; roles and content are never promoted to local system instructions.
    pub async fn get_prompt(
        &self,
        name: &str,
        arguments: serde_json::Map<String, Value>,
        policy: &McpReadPolicy,
    ) -> Result<GetPromptResult> {
        policy.validate()?;
        if !policy.allowed_prompts.iter().any(|item| item == name) {
            return Err(Error::Invalid("MCP prompt is not in read allowlist".into()));
        }
        policy.check_size(&arguments)?;
        let result = tokio::time::timeout(
            self.timeout,
            self.service
                .get_prompt(GetPromptRequestParams::new(name).with_arguments(arguments)),
        )
        .await
        .map_err(|_| Error::Internal("MCP prompt read timed out".into()))?
        .map_err(|_| Error::Internal("MCP prompt read failed".into()))?;
        policy.check_size(&result)?;
        if result.messages.len() > policy.max_items {
            return Err(Error::Invalid("MCP prompt exceeds message limit".into()));
        }
        Ok(result)
    }
}
