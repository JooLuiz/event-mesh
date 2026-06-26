type EventMeshValidationResponse =
  | EventMeshValidationResponseError
  | EventMeshValidationResponseSuccess;

interface EventMeshValidationResponseError {
  isValid: false;
  errorMessage: string;
}

interface EventMeshValidationResponseSuccess {
  isValid: true;
  typedMessage?: EventMeshMessage;
}

type EventMeshSubscribers = Map<string, Map<string, Set<EventMeshCallback>>>;

type TopicType = string;
type EventType = string;
