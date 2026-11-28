package internal

import (
	"reflect"
	"testing"
)

func TestValid(t *testing.T) {
	tests := []struct {
		name  string
		board []int
		col   int
		want  bool
	}{
		{"empty board, any column", []int{}, 2, true},
		{"same column", []int{1}, 1, false},
		{"diagonal right", []int{1}, 2, false},
		{"diagonal left", []int{1}, 0, false},
		{"two rows apart, free", []int{1, 3}, 0, true},
		{"two rows apart, diagonal", []int{1, 3}, 2, false},
		{"two rows apart, same column", []int{1, 3}, 3, false},
		{"long diagonal", []int{0, 2}, 2, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := Valid(tt.board, tt.col)
			if got != tt.want {
				t.Errorf("Valid(%v, %d) = %v, want %v", tt.board, tt.col, got, tt.want)
			}
		})
	}
}

func TestChildren(t *testing.T) {
	tests := []struct {
		name  string
		board []int
		n     int
		want  [][]int
	}{
		{"empty board n=4", []int{}, 4, [][]int{{0}, {1}, {2}, {3}}},
		{"one queen n=4", []int{1}, 4, [][]int{{1, 3}}},
		{"two queens n=4", []int{1, 3}, 4, [][]int{{1, 3, 0}}},
		{"dead end n=4", []int{0, 2}, 4, nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := Children(tt.board, tt.n)
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("Children(%v, %d) = %v, want %v", tt.board, tt.n, got, tt.want)
			}
		})
	}
}

// Children must return copies: changing a child must not change
// the parent board or the other children.
func TestChildrenDoNotShareMemory(t *testing.T) {
	board := make([]int, 1, 10) // extra capacity makes a naive append share memory
	board[0] = 0

	kids := Children(board, 5)
	if len(kids) < 2 {
		t.Fatalf("expected at least 2 children, got %d", len(kids))
	}

	kids[0][len(kids[0])-1] = 99

	if kids[1][len(kids[1])-1] == 99 {
		t.Errorf("children share memory: %v", kids)
	}
	if board[0] != 0 {
		t.Errorf("parent board was modified: %v", board)
	}
}

func TestCountSolutions(t *testing.T) {
	known := map[int]int{
		1:  1,
		2:  0,
		3:  0,
		4:  2,
		5:  10,
		6:  4,
		7:  40,
		8:  92,
		9:  352,
		10: 724,
	}

	for n, want := range known {
		got := CountSolutions([]int{}, n)
		if got != want {
			t.Errorf("CountSolutions([], %d) = %d, want %d", n, got, want)
		}
	}
}

func TestCountSolutionsFromPartialBoard(t *testing.T) {
	// The two solutions for n=4 are [1 3 0 2] and [2 0 3 1].
	tests := []struct {
		board []int
		want  int
	}{
		{[]int{1}, 1},
		{[]int{2}, 1},
		{[]int{0}, 0},
		{[]int{1, 3, 0, 2}, 1}, // complete solution
	}

	for _, tt := range tests {
		got := CountSolutions(tt.board, 4)
		if got != tt.want {
			t.Errorf("CountSolutions(%v, 4) = %d, want %d", tt.board, got, tt.want)
		}
	}
}
