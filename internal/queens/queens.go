package internal

//board[r] - column of queen in the row i

// Valid reports whether a queen can be placed in column col
// of the next row (row len(board)).
func Valid(board []int, col int) bool {
	newRow := len(board)

	for row := 0; row < len(board); row++ {
		c := board[row]

		if c == col {
			return false // same col
		}
		if abs(c-col) == newRow-row {
			return false // same diagonal
		}
	}
	return true
}

func abs(x int) int {
	if x < 0 {
		return -x
	}
	return x
}

// Children returns all valid boards that extend board by one queen
// placed in the next row (row len(board)) of an n×n board.
// Each child is a new slice, so the original board is never modified.
// An empty result means the branch is a dead end (or board is already complete).
func Children(board []int, n int) [][]int {
	var result [][]int

	for col := 0; col < n; col++ {
		if !Valid(board, col) {
			continue
		}
		child := make([]int, len(board)+1)
		copy(child, board)
		child[len(board)] = col
		result = append(result, child)
	}
	return result
}

// CountSolutions returns the number of complete solutions of the
// n-queens problem that can be reached from the partial board.
// An empty board returns the total number of solutions for n.
func CountSolutions(board []int, n int) int {
	if len(board) == n {
		return 1
	}
	total := 0
	for _, child := range Children(board, n) {
		total += CountSolutions(child, n)
	}
	return total
}
