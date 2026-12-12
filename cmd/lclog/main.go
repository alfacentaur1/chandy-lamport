// Command lclog merges the logs of all nodes into one history ordered by
// the Lamport clock, and checks that the clocks respect causality.
//
// Usage:
//
//	go run ./cmd/lclog [-check] [-match REGEX] logs/*.log
//
// Every log line carries lc, the Lamport time of its node. Sorting all
// lines by (lc, node) gives one total order of the events of the whole
// system that is consistent with causality: if event a happened before
// event b (same node earlier, or a is the sending and b the receiving of
// one message, or a chain of these), a comes first. Events that come
// out in some order without such a chain were concurrent; the order
// between them carries no meaning. (Telling concurrent events apart
// would need vector clocks.) Wall-clock times of different machines
// cannot be compared this way: they are not synchronized.
//
// -check verifies the clock condition on the logs of nodes started with
// -v, which log every message: for every message, the receiver's lc at
// RECV must be larger than the sender's lc at SEND. Messages are paired
// by sender, incarnation and number (from, inc, seq). It exits with 1 if
// a pair breaks the condition.
package main

import (
	"bufio"
	"cmp"
	"flag"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// line is one log line with the fields lclog needs.
type line struct {
	lc     int
	node   string
	file   int // index of the file, then
	index  int // line number in it: the original order for equal (lc, node)
	text   string
	fields map[string]string
}

func main() {
	check := flag.Bool("check", false, "check lc(RECV) > lc(SEND) for every message (needs logs of nodes run with -v)")
	match := flag.String("match", "", "print only lines matching this regular expression")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: lclog [-check] [-match REGEX] logs/*.log")
		flag.PrintDefaults()
	}
	flag.Parse()
	if flag.NArg() == 0 {
		flag.Usage()
		os.Exit(2)
	}
	var re *regexp.Regexp
	if *match != "" {
		var err error
		if re, err = regexp.Compile(*match); err != nil {
			fmt.Fprintln(os.Stderr, "error: -match:", err)
			os.Exit(2)
		}
	}

	var lines []line
	skipped := 0
	for i, path := range flag.Args() {
		got, n, err := readLog(path, i)
		if err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			os.Exit(1)
		}
		lines = append(lines, got...)
		skipped += n
	}
	slices.SortStableFunc(lines, func(a, b line) int {
		return cmp.Or(cmp.Compare(a.lc, b.lc), cmp.Compare(a.node, b.node),
			cmp.Compare(a.file, b.file), cmp.Compare(a.index, b.index))
	})

	if !*check {
		w := bufio.NewWriter(os.Stdout)
		defer w.Flush()
		for _, l := range lines {
			if re == nil || re.MatchString(l.text) {
				fmt.Fprintf(w, "%7d %-22s %s\n", l.lc, l.node, l.text)
			}
		}
		if skipped > 0 {
			fmt.Fprintf(os.Stderr, "%d lines without lc or node skipped\n", skipped)
		}
		return
	}
	if !checkCausality(lines) {
		os.Exit(1)
	}
}

// readLog reads one log file. Lines without lc or node are skipped and
// counted.
func readLog(path string, file int) ([]line, int, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	defer f.Close()

	var lines []line
	skipped := 0
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1024*1024), 16*1024*1024) // snapshot lines can be long
	for i := 0; sc.Scan(); i++ {
		text := sc.Text()
		fields := parse(text)
		lc, err := strconv.Atoi(fields["lc"])
		if err != nil || fields["node"] == "" {
			skipped++
			continue
		}
		// Without the time stamp the merged lines are easier to read.
		short := text
		if strings.HasPrefix(short, "time=") {
			if _, rest, ok := strings.Cut(short, " "); ok {
				short = rest
			}
		}
		lines = append(lines, line{lc: lc, node: fields["node"], file: file, index: i, text: short, fields: fields})
	}
	if err := sc.Err(); err != nil {
		return nil, 0, fmt.Errorf("%s: %w", path, err)
	}
	return lines, skipped, nil
}

// parse splits a line of log/slog's text format (key=value pairs,
// values quoted when they contain spaces) into its fields.
func parse(s string) map[string]string {
	fields := make(map[string]string)
	for s != "" {
		s = strings.TrimLeft(s, " ")
		key, rest, ok := strings.Cut(s, "=")
		if !ok || strings.Contains(key, " ") {
			break
		}
		var val string
		if strings.HasPrefix(rest, `"`) {
			end := 1
			for end < len(rest) && rest[end] != '"' {
				if rest[end] == '\\' {
					end++
				}
				end++
			}
			if end >= len(rest) {
				break // unterminated quote
			}
			if v, err := strconv.Unquote(rest[:end+1]); err == nil {
				val = v
			} else {
				val = rest[1:end]
			}
			rest = rest[end+1:]
		} else {
			val, rest, _ = strings.Cut(rest, " ")
		}
		// The first occurrence wins: "node" is the node that logged the
		// line; a second "node" (e.g. in NODE_DOWN, the dead node) does
		// not replace it. It is kept as "node#2", as the viewer names it.
		if _, dup := fields[key]; dup {
			key += "#2"
		}
		fields[key] = val
		s = rest
	}
	return fields
}

// msgKey identifies one message: its sender, the sender's incarnation
// and the message number.
type msgKey struct {
	from, inc, seq string
}

// checkCausality pairs every RECV with its SEND and checks that the
// receiver's clock is larger. It prints a summary and every violation
// and reports whether there was none.
func checkCausality(lines []line) bool {
	sends := make(map[msgKey]line)
	for _, l := range lines {
		if l.fields["msg"] == "SEND" && l.fields["seq"] != "" {
			sends[msgKey{l.node, l.fields["inc"], l.fields["seq"]}] = l
		}
	}
	if len(sends) == 0 {
		fmt.Println("no SEND lines with seq: start the nodes with -v to log every message")
		return true
	}

	pairs, violations, unmatched := 0, 0, 0
	for _, l := range lines {
		if l.fields["msg"] != "RECV" || l.fields["seq"] == "" {
			continue
		}
		s, ok := sends[msgKey{l.fields["from"], l.fields["inc"], l.fields["seq"]}]
		if !ok {
			unmatched++ // the sender's log is not among the files, or it logged without -v
			continue
		}
		pairs++
		if l.lc <= s.lc {
			violations++
			fmt.Printf("VIOLATION %s %s seq %s: SEND lc=%d on %s, RECV lc=%d on %s\n",
				l.fields["type"], s.node, l.fields["seq"], s.lc, s.node, l.lc, l.node)
		}
	}
	fmt.Printf("%d messages checked, %d violations of lc(RECV) > lc(SEND), %d RECV without a SEND in the logs\n",
		pairs, violations, unmatched)
	return violations == 0
}
