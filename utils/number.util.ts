export class NumberUtil {
  public static cleanNumericValue(value: string) {
    if (
      value === null ||
      value === undefined ||
      value === '' ||
      value === '-'
    ) {
      return null;
    }

    const cleaned = String(value).replace(/,/g, '').trim();
    if (cleaned === '') return null;

    const num = Number(cleaned);
    if (Number.isNaN(num)) {
      return { __error: `Invalid numeric value "${value}"` };
    }

    return num;
  }
}
