use bytes::Bytes;
use futures::stream;
use rig_agent::run::{
    AgentRun, AgentRunStep, ModelTurn, PendingToolCall, RunSpec, prepare_request,
};
use rig_core::{
    completion::{CompletionRequest, CompletionResponse, ToolDefinition},
    driver::{Exchange, Model, Opened, Opening, Transport},
    message::ToolName,
    providers::{anthropic::AnthropicConfig, openai::OpenAIConfig},
    tool::{ToolOutput, ToolResult},
    wire::{Body, Encoded, Wire, WireFrame},
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

#[derive(Clone)]
struct Replay {
    responses: Arc<Mutex<Vec<Vec<u8>>>>,
    requests: Arc<Mutex<Vec<Value>>>,
}
impl Replay {
    fn new(bodies: &[Value]) -> Self {
        Self {
            responses: Arc::new(Mutex::new(
                bodies
                    .iter()
                    .rev()
                    .map(|v| serde_json::to_vec(v).unwrap())
                    .collect(),
            )),
            requests: Arc::new(Mutex::new(Vec::new())),
        }
    }
}
impl<W> Transport<W> for Replay
where
    W: Wire<Payload = Encoded, Frame = WireFrame>,
{
    fn send(&self, payload: Encoded, _: Exchange) -> Opening<WireFrame> {
        if let Body::Bytes(bytes) = payload.request.body() {
            self.requests
                .lock()
                .unwrap()
                .push(serde_json::from_slice(bytes).unwrap());
        }
        let response = Bytes::from(self.responses.lock().unwrap().pop().unwrap());
        Opening::ready(Opened::new(stream::iter(
            payload.framing.split(&response).into_iter().map(Ok),
        )))
    }
}
fn definitions() -> Vec<Arc<ToolDefinition>> {
    vec![Arc::new(ToolDefinition::new(
        ToolName::new("add").unwrap(),
        "add",
        json!({"type":"object","properties":{"x":{"type":"integer"}},"required":["x"]}),
    ))]
}
fn prepared(state: &mut AgentRun) -> (rig_agent::run::PreparedRequest, CompletionRequest) {
    let AgentRunStep::CallModel {
        prompt,
        history,
        turn,
    } = state.next_step().unwrap()
    else {
        panic!("expected model")
    };
    let defs = definitions();
    state.advertise_tools(turn, defs.clone());
    let prepared = prepare_request(
        &RunSpec::new(),
        &Default::default(),
        &history,
        defs,
        None,
        None,
    )
    .unwrap();
    let request = prepared
        .clone()
        .apply(CompletionRequest::new((*prompt).clone()));
    (prepared, request)
}
fn resume(
    state: &mut AgentRun,
    prepared: &rig_agent::run::PreparedRequest,
    response: &CompletionResponse,
    marker: &str,
) {
    state
        .model_response(ModelTurn::from_response(response, prepared))
        .unwrap();
    let saved = serde_json::to_string(state).unwrap();
    assert!(saved.contains(marker));
    *state = serde_json::from_str(&saved).unwrap();
    let AgentRunStep::CallTools { calls } = state.next_step().unwrap() else {
        panic!("expected tools")
    };
    let PendingToolCall::Execute(call) = calls.into_iter().next().unwrap() else {
        panic!("expected executable call")
    };
    state
        .answer(call.answer(ToolResult::success(ToolOutput::text("2"))))
        .unwrap();
}
#[tokio::test]
async fn anthropic_wire_restores_signature_and_tool_result() {
    let replay = Replay::new(&[
        json!({"id":"msg_1","type":"message","role":"assistant","model":"claude-sonnet-4-6","stop_reason":"tool_use","content":[{"type":"thinking","thinking":"plan","signature":"sig_fixture"},{"type":"tool_use","id":"toolu_1","name":"add","input":{"x":1}}],"usage":{"input_tokens":4,"output_tokens":3}}),
        json!({"id":"msg_2","type":"message","role":"assistant","model":"claude-sonnet-4-6","stop_reason":"end_turn","content":[{"type":"text","text":"done"}],"usage":{"input_tokens":4,"output_tokens":3}}),
    ]);
    let model = Model::new(
        AnthropicConfig::new("unused").completion("claude-sonnet-4-6"),
        replay.clone(),
    );
    let mut state = AgentRun::new("hello").max_turns(3);
    let (p, request) = prepared(&mut state);
    let response = model.call(request).await.unwrap();
    resume(&mut state, &p, &response, "sig_fixture");
    let (_, request) = prepared(&mut state);
    model.call(request).await.unwrap();
    let requests = replay.requests.lock().unwrap();
    let text = requests[1].to_string();
    assert!(text.contains("sig_fixture"));
    assert!(text.contains("tool_result"));
    assert!(text.contains("toolu_1"));
}
#[tokio::test]
async fn openai_responses_wire_restores_call_and_tool_result() {
    let replay = Replay::new(&[
        json!({"id":"resp_1","object":"response","created_at":0,"status":"completed","model":"gpt-5.2","output":[{"type":"function_call","id":"fc_1","call_id":"call_1","name":"add","arguments":"{\"x\":1}","status":"completed"}],"tools":[]}),
        json!({"id":"resp_2","object":"response","created_at":0,"status":"completed","model":"gpt-5.2","output":[{"type":"message","id":"msg_1","role":"assistant","status":"completed","content":[{"type":"output_text","text":"done","annotations":[]}]}],"tools":[]}),
    ]);
    let model = Model::new(
        rig_core::providers::openai::responses_api::wire::Responses::new(
            OpenAIConfig::new("unused"),
            "gpt-5.2",
        ),
        replay.clone(),
    );
    let mut state = AgentRun::new("hello").max_turns(3);
    let (p, request) = prepared(&mut state);
    let response = model.call(request).await.unwrap();
    resume(&mut state, &p, &response, "resp_1");
    let (_, request) = prepared(&mut state);
    model.call(request).await.unwrap();
    let requests = replay.requests.lock().unwrap();
    let text = requests[1].to_string();
    assert!(text.contains("function_call_output"));
    assert!(text.contains("call_1"));
}
