// Package merge serves an MxlFlowRedundancySet's output on this node: a
// flow on mxlfs whose grain files, or channels file, are views over the
// member flows' rings. Selecting a member for a slot or a page remaps the
// readers' pages onto that member's; no payload is copied.
//
// The policies here decide what to select and how far the output may be
// published; the engine applies them to the views and the output's
// header.
package merge

import "time"

// Grain is what a member's ring slot holds, as its grain header reads.
type Grain struct {
	Index       uint64
	Invalid     bool
	ValidSlices uint16
	TotalSlices uint16
}

// Member is one member as the discrete policy sees it.
type Member struct {
	Head  uint64                // the member flow's head index
	Grain func(slot uint) Grain // the header of a ring slot
}

// Discrete decides, grain by grain, which member a video or data slot
// shows. A member serves index i when it committed i (its head reached
// it, the slot carries i and is not invalid) and, for video, all slices
// are valid. A data grain's valid slices are its length, so a committed
// data grain is complete.
//
// The primary, at first the first member, serves every grain it has.
// Another member serves a grain the primary skipped at once, and one
// the primary is merely late with after Tolerance, and then becomes the
// primary. An index no member delivers within Skew of the first pass
// that saw a member past it is published from the INVALID placeholder,
// source Placeholder. The budget is time, not grains: a member that
// comes back starts past an index the others are about to deliver, and
// can write several at once. A member's head is at a grain from its
// first slice on, so one still being written at the head is not late.
type Discrete struct {
	Grains      uint // ring depth
	Data        bool // a data flow: committed means complete
	Skew        time.Duration
	Tolerance   time.Duration
	Ordered     bool // keep a primary; false serves first arrival
	Placeholder int  // the source index of the INVALID grain

	Head    uint64 // published head; 0 until the first grain
	Primary int    // -1 until chosen; an ordered set starts on member 0
	Current []int  // source selected per slot

	waitingIndex uint64
	waitingSince time.Time

	lead   uint64      // the highest member head seen
	passed []time.Time // per slot, when lead went past the index it holds

	seen []uint64 // per member, the head Retire last saw
	late []uint64 // per member, how far its head was behind due when it last moved
}

// ToleranceFor is how long a set with skew budget skew waits for a late
// primary before replacing it: half the budget, and no less than 2ms.
// Replacing the primary moves every slot it then serves, one remap per
// slot in every reader, so arrival jitter between members within the
// budget must not do it.
func ToleranceFor(skew time.Duration) time.Duration {
	return max(skew/2, 2*time.Millisecond)
}

// Select is one view slot to point at a source, for the grain of Index.
type Select struct {
	Slot   uint
	Source int
	Index  uint64
}

// NewDiscrete returns a policy for a ring of grains slots whose slots all
// start on the placeholder.
func NewDiscrete(grains uint, placeholder int) *Discrete {
	cur := make([]int, grains)
	for i := range cur {
		cur[i] = placeholder
	}
	return &Discrete{Grains: grains, Placeholder: placeholder, Primary: -1, Current: cur, passed: make([]time.Time, grains), Tolerance: 2 * time.Millisecond}
}

func (d *Discrete) serves(m Member, index uint64) bool {
	if m.Head < index || m.Head-index > uint64(d.Grains)-2 {
		return false // not committed yet, or already overwritten
	}
	g := m.Grain(uint(index % uint64(d.Grains)))
	if g.Index != index || g.Invalid {
		return false
	}
	return d.Data || g.ValidSlices >= g.TotalSlices
}

// Step advances the published head as far as the members allow at now.
// It returns the selects to apply, in index order, before the new head
// is published, and
// how long until a pending decision times out (0 when none waits).
func (d *Discrete) Step(members []Member, now time.Time) (selects []Select, head uint64, wait time.Duration) {
	if d.Ordered && d.Primary < 0 {
		d.Primary = 0
	}
	var lead uint64
	for _, m := range members {
		if m.Head > lead {
			lead = m.Head
		}
	}
	if d.Head == 0 && lead > 0 {
		d.Head = lead - 1 // start at the leading member's newest grain
	}
	if lead > d.lead {
		for i := max(d.lead, lead-min(lead, uint64(d.Grains)-1)); i < lead; i++ {
			d.passed[i%uint64(d.Grains)] = now
		}
		d.lead = lead
	}
	for d.Head < lead {
		index := d.Head + 1
		slot := uint(index % uint64(d.Grains))
		pick, alt := -1, -1
		for i, m := range members {
			if !d.serves(m, index) {
				continue
			}
			if d.Ordered && i == d.Primary {
				pick = i
			} else if alt < 0 {
				alt = i
			}
		}
		if !d.Ordered && alt >= 0 && pick < 0 {
			pick = alt
		}
		if pick < 0 && alt >= 0 {
			if d.waitingIndex != index {
				d.waitingIndex, d.waitingSince = index, now
			}
			switch {
			case d.Primary < 0 || members[d.Primary].Head >= index:
				pick = alt // the primary skipped it
			case now.Sub(d.waitingSince) >= d.Tolerance:
				pick, d.Primary = alt, alt // the primary is late: replace it
			default:
				return selects, d.Head, d.Tolerance - now.Sub(d.waitingSince)
			}
		}
		if pick < 0 {
			if index == lead {
				break
			}
			// One the leading member's ring no longer holds is not waited for.
			if late := now.Sub(d.passed[slot]); lead-index < uint64(d.Grains)-1 && late < d.Skew {
				return selects, d.Head, d.Skew - late
			}
			pick = d.Placeholder
		}
		if d.Primary < 0 && pick != d.Placeholder {
			d.Primary = pick
		}
		if d.Current[slot] != pick {
			d.Current[slot] = pick
			selects = append(selects, Select{Slot: slot, Source: pick, Index: index})
		}
		d.Head = index
	}
	return selects, d.Head, 0
}

// Retire returns the selects that keep the output's oldest grains true
// while it lags its members. Readers trust every index from
// Head - Grains + 2 on, but a member writes index i + Grains into the
// slot of i. A slot whose source may do that before the next pass moves
// to a member that still holds i and will not, or to the placeholder,
// rather than show the next ring period's grain as i. due is the index
// the clock is at a guard past now. The engine passes that guard before
// every grain boundary, so a member writing at the clock writes nothing
// past due before the next pass. Nothing moves while the output keeps up
// with the members and the clock.
//
// A member may write the grain after its head, or, after a loss, the
// index it would have written had it lost none: due, less how far its
// head was behind due when it last moved. For a member writing at the
// clock that is due. One that commits each grain a period or more after
// its boundary is not taken to write due, or the oldest grain readers
// trust would be retired every grain while it keeps up.
func (d *Discrete) Retire(members []Member, due uint64) (selects []Select) {
	if len(d.seen) != len(members) {
		d.seen, d.late = make([]uint64, len(members)), make([]uint64, len(members))
	}
	for m, mb := range members {
		if mb.Head != d.seen[m] {
			d.seen[m], d.late[m] = mb.Head, due-min(due, mb.Head)
		}
	}
	// next is the highest index member m may write before the next pass.
	next := func(m int) uint64 { return max(members[m].Head+1, due-min(due, d.late[m])) }
	var reach uint64
	for m := range members {
		reach = max(reach, next(m))
	}
	from := uint64(1)
	if d.Head+2 > uint64(d.Grains) {
		from = d.Head + 2 - uint64(d.Grains)
	}
	for i := from; i <= d.Head && i+uint64(d.Grains) <= reach; i++ {
		slot := uint(i % uint64(d.Grains))
		cur := d.Current[slot]
		if cur == d.Placeholder || next(cur) < i+uint64(d.Grains) {
			continue
		}
		to := d.Placeholder
		for m := range members {
			if m != cur && d.serves(members[m], i) && next(m) < i+uint64(d.Grains) {
				to = m
				break
			}
		}
		d.Current[slot] = to
		selects = append(selects, Select{Slot: slot, Source: to, Index: i})
	}
	return selects
}

// Drop returns the selects that move every slot member m serves to
// another member that holds its grain, or to the placeholder, before m's
// ring is replaced by one that holds none of them.
func (d *Discrete) Drop(members []Member, m int) (selects []Select) {
	for slot, cur := range d.Current {
		if cur != m {
			continue
		}
		// The index the slot holds below the published head.
		back := (d.Head%uint64(d.Grains) + uint64(d.Grains) - uint64(slot)) % uint64(d.Grains)
		to, index := d.Placeholder, uint64(0)
		if d.Head >= back {
			index = d.Head - back
			for o := range members {
				if o != m && d.serves(members[o], index) {
					to = o
					break
				}
			}
		}
		d.Current[slot] = to
		selects = append(selects, Select{Slot: uint(slot), Source: to, Index: index})
	}
	return selects
}

// PageSamples is how many 32-bit samples one page of a channel holds.
const PageSamples = 4096 / 4

// coverage is what one member holds of the page in one ring slot.
type coverage struct {
	n      uint64 // absolute page number
	to     uint64 // samples [n*PageSamples, to) arrived without a gap
	broken bool   // a gap: the member does not hold the page whole
	valid  bool
}

// Audio decides, page by page of every channel's ring, which member a
// view page shows, from the sample ranges members are reported to have
// committed. A page takes the primary, at first the first member, while
// it holds the page without a gap, another member that does when the
// primary has a gap or is late beyond Tolerance, and the silence source
// when no member holds it whole within Skew samples of the leading
// member.
//
// libmxl fills the samples a writer skips with zeros on its next commit
// and moves the head over them, so a gap in a member's writes arrives as
// a committed run of zeros. Members carry the same samples, so one that
// holds zeros where another does not holds a gap, however short. With
// Zeros set, a member whose committed samples at the head are zeros
// counts as not holding them while another member that committed them
// holds samples that are not. A run of at least Run samples counts so
// also while a member within Skew of the head may yet commit samples
// that are not, and is waited for as long as Skew allows; a shorter one is
// served as it is once no committed member holds more. Where every
// member holds zeros, as in digital silence, they are served as before.
type Audio struct {
	Pages     uint64 // pages per channel ring
	Skew      uint64 // in samples
	Tolerance time.Duration
	Silence   int
	Ahead     uint64 // samples the clock advances between two passes
	// Run is the samples of zeros, 1 ms, that read as a gap a writer
	// left even before another member has committed the same samples.
	// NewAudio sets 1 ms at 48 kHz; the engine sets it from the flow's
	// rate. Zero counts as one.
	Run uint64

	// Zeros returns the first sample in [from, to) that lies in a run of
	// at least run samples of zeros on every channel member m holds, or
	// to when none does; the run may reach into [lo, from) and [to, hi).
	// [lo, hi) is a range m committed without a gap. Nil reads no samples.
	Zeros func(m int, lo, from, to, hi, run uint64) uint64
	// Content returns the first sample in [from, to) that is not zero on
	// every channel member m holds, or to when none is. Nil reads no
	// samples.
	Content func(m int, from, to uint64) uint64

	Head    uint64 // published head: the exclusive end of the samples
	Primary int
	Current []int // source per page slot

	// Held are sample ranges a member holds that are not counted yet and
	// will be within a pass or two; the head is not published as silence
	// inside one of them.
	Held []Span

	cov          [][]coverage
	evHead       []uint64
	batch        []uint64 // per member, the range it last committed at once
	started      bool
	waitingPage  uint64
	waitingSince time.Time
	bad          []bool   // scratch for zeros
	brief        []bool   // scratch for zeros
	hides        []bool   // scratch for zeros
	upto         []uint64 // scratch for Step
	seen         []seen   // per member, what under read
	holds        []uint64 // scratch for zeros
}

// NewAudio returns a policy for members rings of pages pages each.
func NewAudio(members int, pages uint64, silence int) *Audio {
	a := &Audio{Pages: pages, Silence: silence, Primary: 0, Tolerance: 2 * time.Millisecond, Run: 48,
		Current: make([]int, pages), cov: make([][]coverage, members), evHead: make([]uint64, members),
		batch: make([]uint64, members), waitingPage: ^uint64(0)}
	for i := range a.Current {
		a.Current[i] = silence
	}
	for m := range a.cov {
		a.cov[m] = make([]coverage, pages)
	}
	return a
}

// Committed records that member committed samples [start, end).
func (a *Audio) Committed(member int, start, end uint64) {
	if !a.started {
		// Publish from the first page boundary on: the page the first
		// arrival starts in is not known whole for any member, and would
		// be served as silence.
		a.Head, a.started = (start+PageSamples-1)/PageSamples*PageSamples, true
	}
	for n := start / PageSamples; n*PageSamples < end; n++ {
		c := &a.cov[member][n%a.Pages]
		lo, hi := max(start, n*PageSamples), min(end, (n+1)*PageSamples)
		if !c.valid || c.n != n {
			*c = coverage{n: n, to: n * PageSamples, valid: true}
		}
		// A range may start before the last one's end: two mirrors of a
		// member's flow into this node each report their own runs.
		if lo > c.to {
			c.broken = true
		} else if !c.broken {
			c.to = max(c.to, hi)
		}
	}
	if end > a.evHead[member] {
		a.evHead[member] = end
	}
	// libmxl writes at most half the buffer at once; a longer range is a
	// local member's head moving over a gap.
	a.batch[member] = min(end-start, a.Pages*PageSamples/2)
}

// Span is the samples [From, To).
type Span struct{ From, To uint64 }

// held reports whether sample s is in a range a member holds uncounted.
func (a *Audio) held(s uint64) bool {
	for _, h := range a.Held {
		if h.From <= s && s < h.To {
			return true
		}
	}
	return false
}

// PageSelect is one page slot to point at a source in every channel.
type PageSelect struct {
	Page   uint64
	Source int
}

// Step advances the published head as far as the members allow at now.
func (a *Audio) Step(now time.Time) (selects []PageSelect, head uint64, wait time.Duration) {
	var lead uint64
	for _, h := range a.evHead {
		lead = max(lead, h)
	}
	for a.started && a.Head < lead {
		n := a.Head / PageSamples
		p := n % a.Pages
		if len(a.upto) != len(a.cov)+1 {
			a.upto = make([]uint64, len(a.cov)+1)
		}
		upto := a.upto
		clear(upto)
		pick, alt := -1, -1
		for m := range a.cov {
			c := a.cov[m][p]
			if c.valid && c.n == n && !c.broken {
				upto[m] = c.to
			}
		}
		if a.zeros(n, a.Current[p], upto, lead, now) {
			break
		}
		for m := range a.cov {
			if upto[m] <= a.Head {
				continue
			}
			if m == a.Primary {
				pick = m
			} else if alt < 0 || upto[m] > upto[alt] {
				alt = m
			}
		}
		if pick < 0 && alt >= 0 {
			if a.waitingPage != n {
				a.waitingPage, a.waitingSince = n, now
			}
			gap := (a.cov[a.Primary][p].valid && a.cov[a.Primary][p].n == n && a.cov[a.Primary][p].broken) ||
				a.evHead[a.Primary] > a.Head
			switch {
			case gap:
				pick = alt
			case now.Sub(a.waitingSince) >= a.Tolerance:
				pick, a.Primary = alt, alt
			default:
				return selects, a.Head, a.Tolerance - now.Sub(a.waitingSince)
			}
		}
		if pick < 0 {
			if lead < a.Head+a.Skew || a.held(a.Head) || a.coming(lead) {
				break
			}
			pick = a.Silence
			clear(upto)
			upto[pick] = min((n+1)*PageSamples, lead)
		}
		if a.Current[p] != pick {
			a.Current[p] = pick
			selects = append(selects, PageSelect{Page: p, Source: pick})
		}
		a.Head = upto[pick]
	}
	return selects, a.Head, 0
}

// zeros applies Zeros to upto, what each member holds of page n at the
// head. A member holding zeros further on holds only up to them for now.
// One holding zeros at the head holds nothing while another member holds
// more than zeros there, and neither does one with zeros under samples
// of the page already published from cur that are not zeros: the page
// would show them in their place. A run there is waited over as a run at
// the head is; shorter zeros are not.
//
// While no member holds more than zeros, one holding a run at the head,
// and one that is coming has not committed it, the head stays. A member
// that does not come delays the output until it is further behind than
// that, and members that hold the same silence apart delay it to the last
// of them. Zeros shorter than a run are not waited for: once no committed
// member holds more, they are served as they are, as far as they reach.
// It reports whether the head has to stay.
func (a *Audio) zeros(n uint64, cur int, upto []uint64, lead uint64, now time.Time) (hold bool) {
	if a.Zeros == nil {
		return false
	}
	start := n * PageSamples
	prefix := false
	if cur >= 0 && cur < len(a.cov) && start < a.Head {
		c := a.cov[cur][n%a.Pages]
		prefix = c.valid && c.n == n && !c.broken && c.to >= a.Head
	}
	content, run, brief := false, false, false
	if len(a.bad) != len(a.cov) {
		a.bad, a.brief, a.hides = make([]bool, len(a.cov)), make([]bool, len(a.cov)), make([]bool, len(a.cov))
	}
	if len(a.holds) != len(upto) {
		a.holds = make([]uint64, len(upto))
	}
	held := a.holds
	copy(held, upto)
	for m := range a.cov {
		a.bad[m], a.brief[m], a.hides[m] = false, false, false
		switch {
		case upto[m] > a.Head:
			var short, long bool
			if prefix && m != cur {
				short, long = a.under(m, cur, n)
				a.hides[m] = short || long
			}
			switch {
			case long || a.zerosIn(m, n, a.Head, a.Head+1, a.run()) == a.Head:
				a.bad[m], run = true, true
			case short || a.zerosIn(m, n, a.Head, a.Head+1, 1) == a.Head:
				a.brief[m], brief = true, true
			default:
				content = true
			}
		}
	}
	switch {
	case content:
		// A member holding samples at the head is served up to a run, or
		// to where it holds zeros another member does not. Only the
		// primary is served while it holds them, so only its own stop is
		// looked for then.
		p := a.Primary
		primary := p >= 0 && p < len(a.cov) && held[p] > a.Head && !a.bad[p] && !a.brief[p]
		for m := range a.cov {
			switch {
			case a.bad[m] || a.brief[m]:
				upto[m] = 0
			case held[m] > a.Head && (m == p || !primary):
				upto[m] = a.differs(m, n, a.Head, a.zerosIn(m, n, a.Head, held[m], a.run()), held)
			}
		}
		return false
	case brief:
		// No committed member holds more than zeros shorter than a run,
		// at the head or under the published part: served as they are,
		// as far as they reach at the head, so what follows is weighed
		// member by member again.
		for m := range a.cov {
			switch {
			case a.bad[m]:
				upto[m] = 0
			case a.brief[m] && a.zerosIn(m, n, a.Head, a.Head+1, 1) == a.Head:
				upto[m] = a.reach(m, upto[m])
			case a.brief[m]:
				// Brief only for zeros under the published part: it holds
				// samples at the head, served as a member holding them is.
				upto[m] = a.differs(m, n, a.Head, a.zerosIn(m, n, a.Head, held[m], a.run()), held)
			}
		}
		return false
	case !run:
		return false
	}
	// Every member holding the head holds a run there, or zeros the
	// published-part rule holds back. A member still coming may bring the
	// signal, and a page shows one member, so zeros served before it would
	// also replace what was published of the page from that one.
	if a.coming(lead) {
		if a.waitingPage != n {
			// A late primary is not waited for again after this.
			a.waitingPage, a.waitingSince = n, now
		}
		return true
	}
	// Served only as far as the shortest of them reach, as the member they
	// end at may bring the signal next. While cur holds the head as well,
	// the page stays with it.
	reach := ^uint64(0)
	for m, b := range a.bad {
		if b {
			upto[m] = a.reach(m, upto[m])
			reach = min(reach, upto[m])
			if a.hides[m] && held[cur] > a.Head {
				upto[m] = 0
			}
		}
	}
	for m := range upto {
		upto[m] = min(upto[m], reach)
	}
	return false
}

// coming reports whether a member that has not committed the head yet may
// still do so in time: its samples end no further behind lead than Skew
// and the range it commits at once, as the samples of the next one are
// not seen before all of it is there. The range counts up to Skew, so one
// long commit does not hold the output.
func (a *Audio) coming(lead uint64) bool {
	for m, h := range a.evHead {
		if h <= a.Head && h+a.Skew+min(a.batch[m], a.Skew) >= lead {
			return true
		}
	}
	return false
}

// differs returns the first sample in [from, to) where member m holds
// zeros and another member that holds the sample holds one that is not
// zero, or to when there is none. held is what each member holds of
// page n. Zeros every member holding them shares are the signal's and
// are passed over; without Content, every sample is.
func (a *Audio) differs(m int, n, from, to uint64, held []uint64) uint64 {
	if a.Content == nil {
		return to
	}
	for from < to {
		p := a.zerosIn(m, n, from, to, 1)
		if p == to {
			return to
		}
		e := a.Content(m, p, to)
		q := e
		for o := range a.cov {
			if o == m || held[o] <= p {
				continue
			}
			x := min(e, held[o])
			if c := a.Content(o, p, x); c < x {
				q = min(q, c)
			}
		}
		if q < e {
			return q
		}
		from = e
	}
	return to
}

// reach is where the zeros member m holds at the head end, before to, or
// to when Content is nil or m holds no zeros at the head.
func (a *Audio) reach(m int, to uint64) uint64 {
	if a.Content == nil {
		return to
	}
	if c := a.Content(m, a.Head, to); c > a.Head {
		return c
	}
	return to
}

// run is Run, or one sample when it is not set.
func (a *Audio) run() uint64 { return max(a.Run, 1) }

// under reports whether member m holds zeros in the part of page n
// already published from cur where cur holds samples that are not zeros,
// and whether one of them lies in a run of at least Run samples. Zeros
// cur holds there too are the signal's own and do not count. Without
// Content, a run m holds there counts, as long, while cur holds none.
//
// The published part only grows, so what was found of it for the page
// and cur is kept per member and only what was published since is read.
func (a *Audio) under(m, cur int, n uint64) (short, long bool) {
	start := n * PageSamples
	if a.Content == nil {
		long = a.zerosIn(cur, n, start, a.Head, a.run()) == a.Head && a.zerosIn(m, n, start, a.Head, a.run()) < a.Head
		return long, long
	}
	if len(a.seen) != len(a.cov) {
		a.seen = make([]seen, len(a.cov))
	}
	k := &a.seen[m]
	if !k.valid || k.n != n || k.cur != cur || k.to > a.Head {
		*k = seen{valid: true, n: n, cur: cur, to: start}
	}
	for from := k.to; !k.long && from < a.Head; {
		z := a.zerosIn(m, n, from, a.Head, 1)
		if z == a.Head {
			break
		}
		end := a.Content(m, z, a.Head)
		if c := a.Content(cur, z, end); c < end {
			k.short = true
			k.long = a.zerosIn(m, n, c, c+1, a.run()) == c
		}
		from = end
	}
	k.to = a.Head
	return k.short, k.long
}

// seen is what under found of the published part of page n from cur
// for one member: the part before to, and whether it holds zeros, and a
// run, under samples that are not zeros.
type seen struct {
	valid       bool
	n, to       uint64
	cur         int
	short, long bool
}

// zerosIn is Zeros with run for member m over [from, to) of page n, which m holds
// from the page's start, looking as far as m committed without a gap
// into the pages before and after.
func (a *Audio) zerosIn(m int, n, from, to, run uint64) uint64 {
	start, end := n*PageSamples, (n+1)*PageSamples
	lo, hi := start, a.cov[m][n%a.Pages].to
	if n > 0 {
		if c := a.cov[m][(n-1)%a.Pages]; c.valid && c.n == n-1 && !c.broken && c.to == start {
			lo = start - PageSamples
		}
	}
	if hi == end {
		if c := a.cov[m][(n+1)%a.Pages]; c.valid && c.n == n+1 && !c.broken {
			hi = c.to
		}
	}
	return a.Zeros(m, lo, from, to, hi, run)
}

// whole returns, of the members holding page slot p's page whole from its
// start to end, in member order, the first that holds no zeros there, or
// the first of them when all do; ok reports whether any holds it.
func (a *Audio) whole(p uint64, n, end uint64, holds func(m int) bool) (to int, ok bool) {
	to = -1
	for m := range a.cov {
		c := a.cov[m][p]
		if !c.valid || c.n != n || c.broken || c.to < end || !holds(m) {
			continue
		}
		if a.Zeros == nil || a.zerosIn(m, n, n*PageSamples, end, a.run()) == end {
			return m, true
		}
		if to < 0 {
			to = m
		}
	}
	return to, to >= 0
}

// Drop returns the page selects that move every page member m serves to
// another member that holds it whole, or to silence, before m's ring is
// replaced by one that holds none of them. It forgets what m committed.
func (a *Audio) Drop(m int) (selects []PageSelect) {
	for p, cur := range a.Current {
		if cur != m {
			continue
		}
		to := a.Silence
		if a.Head > 0 {
			// The page the slot holds below the published head.
			last := (a.Head - 1) / PageSamples
			if back := (last%a.Pages + a.Pages - uint64(p)) % a.Pages; last >= back {
				n := last - back
				if o, ok := a.whole(uint64(p), n, min((n+1)*PageSamples, a.Head), func(o int) bool { return o != m }); ok {
					to = o
				}
			}
		}
		a.Current[p] = to
		selects = append(selects, PageSelect{Page: uint64(p), Source: to})
	}
	// Its new ring has committed nothing: neither a page nor a head that
	// would read as the member having skipped what it never wrote.
	a.cov[m] = make([]coverage, a.Pages)
	a.evHead[m] = 0
	// What under read of m's ring, or against it, holds for it no more.
	for i := range a.seen {
		if i == m || a.seen[i].cur == m {
			a.seen[i] = seen{}
		}
	}
	return selects
}

// Retire returns the page selects that keep the output's oldest samples
// true while it lags its members by more than half the buffer. Readers
// trust samples from Head minus half the buffer on, but a member writing
// sample s overwrites s minus the buffer. A page whose source may write
// over its trusted samples before the next pass moves to a member that
// holds the page whole and will not, or to silence. A member is taken to
// write its next batch as long as its last one. due is the sample index
// the clock is at.
func (a *Audio) Retire(due uint64) (selects []PageSelect) {
	if !a.started {
		return nil
	}
	length := a.Pages * PageSamples
	// reach is the first sample member m does not overwrite before the
	// next pass: past its last batch, or past what is due by then.
	reach := func(m int) uint64 {
		w := max(a.evHead[m], due) + a.Ahead + a.batch[m]
		return w - min(w, length)
	}
	var most uint64
	for m := range a.cov {
		most = max(most, reach(m))
	}
	lo := a.Head - min(a.Head, length/2)
	for n := lo / PageSamples; ; n++ {
		first := max(lo, n*PageSamples)
		if first >= a.Head || first >= most {
			break
		}
		p := n % a.Pages
		cur := a.Current[p]
		if cur == a.Silence || first >= reach(cur) {
			continue
		}
		to := a.Silence
		if m, ok := a.whole(p, n, min((n+1)*PageSamples, a.Head), func(m int) bool { return m != cur && first >= reach(m) }); ok {
			to = m
		}
		a.Current[p] = to
		selects = append(selects, PageSelect{Page: p, Source: to})
	}
	return selects
}
