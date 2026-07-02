type ValidationResponseWithTypedMessage =
  | ValidationResponseError
  | ValidationResponseSuccessWithTypedMessage;

type ValidationResponse = ValidationResponseError | ValidationResponseSuccess;

interface ValidationResponseError {
  isValid: false;
  errorMessage: string;
}

interface ValidationResponseSuccess {
  isValid: true;
}
interface ValidationResponseSuccessWithTypedMessage extends ValidationResponseSuccess {
  typedMessage: EventMeshMessage;
}

type GenericSubscribers<T> = Map<string, Map<string, Set<T>>>;

interface BaseMessage {
  topic: string;
  event: string;
}
