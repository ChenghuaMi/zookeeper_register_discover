package main

import (
	"context"
	"fmt"
	"github.com/go-zookeeper/zk"
	"sync"
	"time"
)

type Register struct {
	conn           *zk.Conn
	sessionTimeout time.Duration
	servers        []string //服务地址

	serverName string //服务名称
}

func NewRegister(servers []string, serverName string, sessionTimeout time.Duration) *Register {
	return &Register{
		sessionTimeout: sessionTimeout,
		servers:        servers,

		serverName: serverName,
	}
}
func (r *Register) Connect() error {
	conn, _, err := zk.Connect(r.servers, r.sessionTimeout)
	if err != nil {
		return err
	}
	r.conn = conn

	return nil
}
func (r *Register) Close() {
	if r.conn != nil {
		r.conn.Close()
	}
}
func (r *Register) RegisterAddr(addr string) error {
	rootPath := fmt.Sprintf("/service/%s", r.serverName)
	exists, _, err := r.conn.Exists(rootPath)
	if err != nil {
		return err
	}
	if !exists {
		//创建根节点
		fmt.Println("创建根节点")
		ss, err := r.conn.Create(rootPath, nil, 0, zk.WorldACL(zk.PermAll))
		fmt.Println("ss:", ss)
		fmt.Println("ss err:", err)
	}

	//创建临时节点
	childNode := fmt.Sprintf("%s/%s", rootPath, addr)
	fmt.Println("childNode:", childNode)
	exists, _, err = r.conn.Exists(childNode)
	if err != nil {
		return fmt.Errorf("create child node error")
	}
	if exists {
		return fmt.Errorf("child node already register")
	}
	_, err = r.conn.Create(childNode, []byte(addr), zk.FlagEphemeral, zk.WorldACL(zk.PermAll))
	if err != nil {
		return fmt.Errorf("create child node error")
	}
	return nil
}

type ServiceDiscover struct {
	servers     []string
	conn        *zk.Conn
	sessionTime time.Duration
	serverName  string
	serverList  []string
	mu          sync.Mutex
}

func NewServiceDiscover(servers []string, serverName string, sessionTime time.Duration) *ServiceDiscover {
	return &ServiceDiscover{
		servers:     servers,
		sessionTime: sessionTime,
		serverName:  serverName,
	}
}
func (d *ServiceDiscover) Connect() error {
	conn, _, err := zk.Connect(d.servers, d.sessionTime)
	if err != nil {
		return err
	}
	d.conn = conn
	return nil
}
func (d *ServiceDiscover) Close() {
	if d.conn != nil {
		d.conn.Close()
	}
}
func (d *ServiceDiscover) GetServerList() error {
	rootPath := fmt.Sprintf("/service/%s", d.serverName)
	serverList, _, err := d.conn.Children(rootPath)
	if err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.serverList = serverList
	return nil
}
func (d *ServiceDiscover) UpdateServerList() error {
	fmt.Println("66666====")
	rootPath := fmt.Sprintf("/service/%s", d.serverName)
	_, _, evChan, err := d.conn.ChildrenW(rootPath)
	if err != nil {
		fmt.Println("childrenW err:", err)
		return err
	}
	fmt.Println("77777====")

	for ev := range evChan {
		fmt.Printf("get ev %#v", ev)
		if ev.Type == zk.EventNodeChildrenChanged && ev.Path == "/service/users" {
			if err = d.GetServerList(); err != nil {

				return err
			}
			fmt.Println("xxx:", d.serverList)
		}
		_, _, evChan, err = d.conn.ChildrenW(rootPath)
		if err != nil {
			return err
		}
	}
	return nil
}
func main() {
	servers := []string{"127.0.0.1:55933"}
	serverName := "users"
	sessionTimeout := 5 * time.Second
	go func() {
		r := NewRegister(servers, serverName, sessionTimeout)
		if err := r.Connect(); err != nil {
			fmt.Println("register connect error:", err)
			return
		}
		defer r.Close()
		if err := r.RegisterAddr("110.110:111"); err != nil {
			fmt.Println("register err:", err)
			return
		}
		select {}
	}()
	time.Sleep(2 * time.Second)
	d := NewServiceDiscover(servers, serverName, sessionTimeout)
	if err := d.Connect(); err != nil {
		fmt.Println("discover connect err:", err)
		return
	}
	defer d.Close()
	d.GetServerList()
	go d.UpdateServerList()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tk := time.NewTicker(3 * time.Second)
	defer tk.Stop()
	for {
		select {
		case <-ctx.Done():
			fmt.Println("done.")
		case <-tk.C:
			fmt.Println(d.serverList)
		}
	}

}
