package executor

// reapPager keeps one reaper's cursor across sweeps. It is used from the
// reaper's own sweep only, which never runs concurrently with itself.
type reapPager struct{ cur ReapCursor }

// after is the cursor to list from this sweep.
func (p *reapPager) after() ReapCursor { return p.cur }

// advance records the page a sweep listed: n rows, the last at last. A full
// page means more rows may follow, so the next sweep continues after it; a
// short page is the end of the list, so the next sweep starts over.
func (p *reapPager) advance(n int, last ReapCursor) {
	if n < ReapPageSize {
		p.cur = ReapCursor{}
		return
	}
	p.cur = last
}

// advancePager records a listed page of candidates on the pager.
func advancePager[T interface{ Cursor() ReapCursor }](p *reapPager, page []T) {
	var last ReapCursor
	if len(page) > 0 {
		last = page[len(page)-1].Cursor()
	}
	p.advance(len(page), last)
}
