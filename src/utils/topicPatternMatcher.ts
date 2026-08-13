import {
  TOPIC_WORD_SEPARATOR,
  MULTI_WORD_WILDCARD,
  SINGLE_WORD_WILDCARD,
} from "../constants/shared.constants.js";

const splitTopicIntoWords = (topic: string): string[] =>
  topic.split(TOPIC_WORD_SEPARATOR);

const doesTopicPatternMatch = (
  subscriptionPattern: string,
  publishedTopic: string,
): boolean => {
  const patternWords = splitTopicIntoWords(subscriptionPattern);
  const topicWords = splitTopicIntoWords(publishedTopic);
  const memoizedResults = new Map<string, boolean>();

  const matchesFromIndices = (
    patternIndex: number,
    topicIndex: number,
  ): boolean => {
    const cacheKey = `${patternIndex}:${topicIndex}`;
    const cachedResult = memoizedResults.get(cacheKey);

    if (cachedResult !== undefined) return cachedResult;

    if (patternIndex === patternWords.length) {
      const hasConsumedAllTopicWords = topicIndex === topicWords.length;
      memoizedResults.set(cacheKey, hasConsumedAllTopicWords);
      return hasConsumedAllTopicWords;
    }

    const currentPatternWord = patternWords[patternIndex];
    const hasTopicWordsLeft = topicIndex < topicWords.length;

    let isMatch = false;

    if (currentPatternWord === MULTI_WORD_WILDCARD) {
      const matchesConsumingZeroWords = matchesFromIndices(
        patternIndex + 1,
        topicIndex,
      );

      const matchesConsumingOneMoreWord =
        hasTopicWordsLeft && matchesFromIndices(patternIndex, topicIndex + 1);

      isMatch = matchesConsumingZeroWords || matchesConsumingOneMoreWord;
    } else if (currentPatternWord === SINGLE_WORD_WILDCARD) {
      isMatch =
        hasTopicWordsLeft &&
        matchesFromIndices(patternIndex + 1, topicIndex + 1);
    } else {
      isMatch =
        hasTopicWordsLeft &&
        currentPatternWord === topicWords[topicIndex] &&
        matchesFromIndices(patternIndex + 1, topicIndex + 1);
    }

    memoizedResults.set(cacheKey, isMatch);
    return isMatch;
  };

  return matchesFromIndices(0, 0);
};

export { doesTopicPatternMatch };
