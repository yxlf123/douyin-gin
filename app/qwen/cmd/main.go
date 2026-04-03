package main

import "sync"

type Node struct {
	x int
}

var a *Node
var once sync.Once

func New(x int) *Node {
	once.Do(func() {
		a = &Node{
			x,
		}
	})
	return a
}

func main() {
	once = sync.Once{}
	New(1)
}
