export class DateUtil {
  public static convertDateToEpoch(dateStr: string) {
    if (!dateStr) return { __error: 'Date is empty' };

    const trimmed = String(dateStr).trim();

    // Basic format check: YYYY-MM-DD
    if (!/^\d{4}-\d{2}-\d{2}$/.test(trimmed)) {
      return {
        __error: `Invalid date format "${dateStr}" (expected YYYY-MM-DD)`,
      };
    }

    const date = new Date(`${trimmed}T00:00:00Z`);
    const time = date.getTime();

    if (Number.isNaN(time)) {
      return { __error: `Invalid date value "${dateStr}"` };
    }

    return Math.floor(time / 1000);
  }

  public static validateTime(value: string) {
    if (value === null || value === undefined || value === '') return null;

    const timeStr = String(value).trim();

    // Very simple HH:MM or HH:MM:SS check
    if (!/^\d{2}:\d{2}(:\d{2})?$/.test(timeStr)) {
      return {
        __error: `Invalid time format "${value}" (expected HH:MM or HH:MM:SS)`,
      };
    }

    return timeStr;
  }
}
