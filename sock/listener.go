package sock

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"
)

type UDPClient struct {
	conn *net.UDPConn
}

const (
	defaultMaxRetries = 3
	defaultTimeout =  5 * time.Second
	defaultBufferSize = 512
)

func (c *UDPClient) Close() error {
	if c.conn != nil {
		return c.conn.Close()
	}

	return nil
}

func NewUDPClient(remoteAddr string) (*UDPClient, error) {
	addr, err := net.ResolveUDPAddr("udp", remoteAddr)
	if err != nil {
		return nil, err
	}

	conn, err := net.DialUDP("udp", nil, addr)

	if err != nil {
		return nil, err
	}

	return &UDPClient{conn: conn}, nil
}

func (c *UDPClient) do(command string, addr string) (string, error) {

	for retries := defaultMaxRetries; retries > 0; retries-- {
		if _, err := c.conn.Write([]byte(command + " " + addr + "\r")); err != nil {
			return "", fmt.Errorf("write Error: %w", err)
		}

		buf := make([]byte, defaultBufferSize)
		c.conn.SetReadDeadline(time.Now().Add(defaultTimeout))

		n, _, err :=c.conn.ReadFromUDP(buf)
		if err != nil {
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				fmt.Printf("Timeout error, retrying... (%d retries left)\n", retries)
				continue
			}

			return "", fmt.Errorf("read err: %w", err)
		}

		response := string(buf[:n])

		return response, nil
	}

	return "", errors.New("request timed out")
}

func (c *UDPClient) ReadVal(addr string) string {
	res, err := c.do("RD", addr)
	if err != nil {
		return ""
	}

	return res
	
}

func (c *UDPClient) WriteVal(addr string, value string) string {
	res, err := c.do("WR", addr + " " + value)
	if err != nil {
		return err.Error()
	}

	return res
}

func (c *UDPClient) Set(addr string) string {
	res, err := c.do("ST", addr)
	if err != nil {
		return ""
	}

	return res
}

func (c *UDPClient) Reset(addr string) string {
	res, err := c.do("RS", addr)
	if err != nil {
		return ""
	}

	return res
}

func (c *UDPClient) ReadSeries( addr string, len int) string {
	res, err := c.do("RDS", addr + " " + strconv.Itoa(len))
	if err != nil {
		return ""
	}

	return res

}

func (c *UDPClient) StringToDM(addr string, len int, data string) string {

	strNum := strconv.Itoa(len)

	extend := " " + strNum + " " + data

	res, err := c.do("WRS", addr + extend)
	if err != nil {
		return ""
	}

	return res
}