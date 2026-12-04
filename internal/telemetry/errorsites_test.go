package telemetry

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// Every ERROR log call in sandboxd's code names its component and kind as literals: the
// counter is fed from them (LogHandler), and a call without them would be counted as
// "unclassified" — or, as a Warn that is really an error, not at all. The scan is by syntax: a
// call of .Error/.ErrorContext on a logger-looking receiver (log, Log, log(), logger, Audit).
func TestEveryErrorLogNamesComponentAndKind(t *testing.T) {
	root, _ := filepath.Abs("../..")
	var missing []string
	checked := 0
	for _, dir := range []string{"internal", "cmd/sandboxd"} {
		_ = filepath.WalkDir(filepath.Join(root, dir), func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			fset := token.NewFileSet()
			f, err := parser.ParseFile(fset, path, nil, 0)
			if err != nil {
				t.Fatal(err)
			}
			ast.Inspect(f, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				sel, ok := call.Fun.(*ast.SelectorExpr)
				if !ok || (sel.Sel.Name != "Error" && sel.Sel.Name != "ErrorContext") || !loggerLike(sel.X) {
					return true
				}
				checked++
				keys := map[string]string{}
				args := flatten(call.Args)
				for i := 0; i+1 < len(args); i++ {
					if k, ok := args[i].(*ast.BasicLit); ok && k.Kind == token.STRING {
						key, _ := strconv.Unquote(k.Value)
						if v, ok := args[i+1].(*ast.BasicLit); ok && v.Kind == token.STRING {
							keys[key], _ = strconv.Unquote(v.Value)
						}
					}
				}
				if Component(keys["component"]) != keys["component"] || keys["component"] == "other" || Kind(keys["kind"]) != keys["kind"] {
					rel, _ := filepath.Rel(root, path)
					missing = append(missing, rel+":"+strconv.Itoa(fset.Position(call.Pos()).Line))
				}
				return true
			})
			return nil
		})
	}
	if checked < 30 {
		t.Fatalf("only %d error log calls found: the scan is not looking where the code is", checked)
	}
	if len(missing) > 0 {
		t.Fatalf("error log calls without a literal component (one of %v) and kind:\n%s", Components, strings.Join(missing, "\n"))
	}
}

func loggerLike(x ast.Expr) bool {
	switch e := x.(type) {
	case *ast.Ident:
		return e.Name == "log" || e.Name == "logger"
	case *ast.SelectorExpr:
		return e.Sel.Name == "Log" || e.Sel.Name == "Audit"
	case *ast.CallExpr:
		if s, ok := e.Fun.(*ast.SelectorExpr); ok {
			return s.Sel.Name == "log" || s.Sel.Name == "With"
		}
	}
	return false
}

// flatten reads through append(attrs, k, v, ...)... to the literal pairs.
func flatten(args []ast.Expr) []ast.Expr {
	var out []ast.Expr
	for _, a := range args {
		if c, ok := a.(*ast.CallExpr); ok {
			if id, ok := c.Fun.(*ast.Ident); ok && id.Name == "append" {
				out = append(out, flatten(c.Args)...)
				continue
			}
		}
		out = append(out, a)
	}
	return out
}
