export function isExplicitServiceRefusalText(message: string): boolean {
  const text=message.toLowerCase().replace(/[\u2018\u2019]/g,"'").replace(/\s+/g," ").trim();
  return /^(?:(?:no(?:[, ]+(?:thanks|thank you))?|n-)[.!?, ]+)*(?:i|we) (?:don't|do not) (?:need|want) (?:it|this|that|(?:your )?help)(?:[.!?, ]+(?:thanks|thank you(?: so much)?))?[.! ]*$/.test(text);
}
