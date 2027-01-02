// Helper functions

export type StackTraceInfo = {
	type: "panic";
	trace: string;
	mainError: string;
};

export type AssertionFailureInfo = {
	type: "assertion";
	output: string;
	mainError: string;
};

/**
 * Extract failure information from log output
 */
export function extractFailureInfo(
	output: string,
): StackTraceInfo | AssertionFailureInfo {
	const lines = output.split("\n");

	const info =
		getNewFinding(lines) ??
		getTraceFromOutput(lines) ??
		getAssertionFailureInfo(lines);

	if (!info) {
		throw new Error("No failure information found");
	}

	return info;
}

/**
 * The first new finding of the run. The fuzzer prints one line per distinct
 * failure, and its shrunk statement on the next line:
 *
 *   dfz-ba374005df x3 [NEW] rows differ (blob where the reference has text)
 *       SELECT X'' || X''
 *
 * A finding that the run did not fully shrink has `[NEW, <why>]`.
 *
 * Two runs that find the same bug print the same id, so the id starts the
 * main error, which becomes the title of the issue.
 */
function getNewFinding(lines: string[]): AssertionFailureInfo | null {
	const index = lines.findIndex((line) =>
		/^dfz-[0-9a-f]{10} x\d+ \[NEW(, [^\]]*)?\] /.test(line),
	);
	if (index === -1) {
		return null;
	}
	const [, id, difference] =
		lines[index]!.match(
			/^(dfz-[0-9a-f]{10}) x\d+ \[NEW(?:, [^\]]*)?\] (.*)$/,
		) ?? [];
	const statement = (lines[index + 1] ?? "").trim();
	return {
		type: "assertion",
		output: lines.slice(index, index + 50).join("\n"),
		mainError: `${id}: ${difference}: ${statement}`,
	};
}

function getTraceFromOutput(lines: string[]): StackTraceInfo | null {
	// Look for panic patterns
	const panicLineIndex = lines.findIndex(
		(line) =>
			line.includes("panicked at") ||
			line.includes("panic occurred") ||
			(line.includes("thread '") && line.includes("panic")),
	);
	if (panicLineIndex === -1) {
		return null;
	}

	const startIndex = panicLineIndex;
	const endIndex = Math.min(lines.length, startIndex + 50);

	const trace = lines.slice(startIndex, endIndex).join("\n");
	const mainError = lines[startIndex] ?? "???";

	return { type: "panic", trace, mainError };
}

function getAssertionFailureInfo(lines: string[]): AssertionFailureInfo | null {
	// Look for oracle failure or assertion patterns (case-insensitive)
	const failureLineIndex = lines.findIndex((line) => {
		const lower = line.toLowerCase();
		return (
			(lower.includes("oracle") &&
				(lower.includes("failure") || lower.includes("mismatch"))) ||
			(lower.includes("assertion") && lower.includes("failed")) ||
			lower.includes("error: oracle failure") ||
			lower.includes("simulation failed:")
		);
	});
	if (failureLineIndex === -1) {
		return null;
	}

	const startIndex = failureLineIndex;
	const endIndex = Math.min(lines.length, startIndex + 50);

	const output = lines.slice(startIndex, endIndex).join("\n");
	const mainError = lines[startIndex] ?? "???";

	return { type: "assertion", output, mainError };
}
