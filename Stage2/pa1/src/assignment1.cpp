/**
 * @assignment1
 * @author  Anirudh Anilkumar <aanilkum@buffalo.edu>, Yash Dattu Sonkamble <yashdatt@buffalo.edu>
 * @version 1.0
 *
 * @section LICENSE
 *
 * This program is free software; you can redistribute it and/or
 * modify it under the terms of the GNU General Public License as
 * published by the Free Software Foundation; either version 2 of
 * the License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful, but
 * WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU
 * General Public License for more details at
 * http://www.gnu.org/copyleft/gpl.html
 *
 * @section DESCRIPTION
 *
 * This contains the main function. Add further description here....
 */

#include <iostream>
#include <stdio.h>
#include <cstring>
#include <cstdlib>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <algorithm>
#include <unistd.h>
#include <sys/types.h>
#include <netdb.h>
#include <vector>
#include <map>
#include <set>

#include "../include/global.h"
#include "../include/logger.h"

using namespace std;

int login = 0; 

#define TRUE 1
#define STDIN 0
#define BACKLOG 5
#define CMD_SIZE 1024
#define BUFFER_SIZE 102400

struct buffer_node{

	char* command;
	char* senderIP;
	char* message;
};

struct client_node{
	int socket_id;
	string ip_address;
	string host_name;
	int port_number;
	int sent_messages;
	int received_messages;
	int logging_status;
    set<string> blocked_clients;
	vector<buffer_node> buffer_list;
};

vector< client_node> connected_clients;

void server_interface(int socket_fd, int port_number);
void client_interface(int socket_fd, int port_number);
void display_author();
void display_port_number(int port_number);
void display_ip_address();
void display_list_of_connected_clients();
void remove_client_from_list(int sock_index);
void response_from_server(char *buffer);
void send_details_to_server(int socket_fd, char* cmd);
void message_received_successful(char* client_ip, char * msg);
void message_send_successful_from_server(char* from_client_ip, char * to_client_ip, char * msg);
void update_sent_messages(int sock_index);
void update_receive_messages(int receiver_socket_fd);
void display_statistics_of_clients();
void login_client_to_list(int client_fd);
void logout_client_from_list(int sock_index);
void send_broadcast_details_to_server(int socket_fd, char* cmd);
void send_block_details_to_server(int socket_fd, char* receiver_ip);
void send_unblock_details_to_server(int socket_fd, char* receiver_ip);
void display_list_of_blocked_clients(const string& client_ip);
void put_msg_into_buffer(char* relayed_message, int receiver_socket_fd);
void send_relogin_details_to_server(int socket_fd);
int refresh_list_of_connected_clients(int socket_fd);
int exit_from_connected_clients_list(int socket_fd);
int client_login(int socket_fd, char* cmd);
int sendall(int s, char *buf, int *len);
int check_ip_address(char *ip);
int check_port_number(char *ip);
int get_socketfd_from_ip_address(char* receiver_ip);
int logout_from_connected_clients_list(int socket_fd);
int get_login_status_of_client(int socket_fd);
int block_client(const string& blockerIP, const string& blockedIP);
int unblock_client(const string& blockingIP, const string& blockedIP);
bool sortbyportnumber(const client_node& client1, const client_node& client2);
bool is_client_present(const string& target_ip);
bool is_ip_blocked(const char* receiver_ip, const char* sender_ip);
char* get_ip_address_from_socketfd(int sock_index);
char* response_to_client();
client_node get_client_details(int socket_fd);

/**
 * main function
 *
 * @param  argc Number of arguments
 * @param  argv The argument list
 * @return 0 EXIT_SUCCESS
 * 
 * @reference PA1 Demo Code
 * 
 */

int main(int argc, char **argv)
{

	/*Init. Logger*/
	cse4589_init_log(argv[2]);

	/* Clear LOGFILE*/
    fclose(fopen(LOGFILE, "w"));

	/*Start Here*/

	if(argc != 3){

		cout<<"Error : Enter Valid Arguments\n";
		exit(EXIT_FAILURE);
	}

	int socket_fd;
	struct addrinfo hints, *res;

	//Setting up hint structure
	memset(&hints, 0, sizeof(hints));

	hints.ai_family = AF_UNSPEC; //IPv4 and IPv6
	hints.ai_socktype = SOCK_STREAM;
	hints.ai_flags = AI_PASSIVE;

	//Filling address structure
	if (getaddrinfo(NULL, argv[2], &hints, &res) != 0)
		cout<<"Getaddrinfo Failed!\n";

	//Socket Creation
	socket_fd = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
	if(socket_fd < 0){
		cout<<"Socket Creation Failed!\n";
		exit(EXIT_FAILURE);
	}

	//Binding
	if(bind(socket_fd, res->ai_addr, res->ai_addrlen) < 0){
		cout<<"Binding Failed\n";
		exit(EXIT_FAILURE);
	}

	freeaddrinfo(res);

	if(strcmp(argv[1], "s") != 0 && strcmp(argv[1], "c") != 0 || strcmp(argv[2], " ") == 0){

		cout<<"Error: 1st Argument : Server(s) or Cilent(c), 2nd Argument : Port Number required"<<endl;
		exit(EXIT_FAILURE);
	}

	if (strcmp(argv[1], "s") == 0)
		server_interface(socket_fd, atoi(argv[2]));

	else if (strcmp(argv[1], "c") == 0){

		client_interface(socket_fd, atoi(argv[2]));
	}
	return 0;
}

/*
@reference PA1 demo code server.c and beej's guide
Function for server interface 
*/
void server_interface(int socket_fd, int port_number){

	int head_socket, selret, sock_index;
	fd_set watch_list, master_list;
	FD_ZERO(&watch_list);
	FD_ZERO(&master_list);
	FD_SET(STDIN, &master_list);
	FD_SET(socket_fd, &master_list);

	if(listen(socket_fd, BACKLOG) < 0){
		cout<<"Unable to Listen\n";
		exit(EXIT_FAILURE);
	}

	head_socket = socket_fd;
	while(TRUE){
		memcpy(&watch_list, &master_list, sizeof(master_list));
		cout<<"\n[PA1-Server@CSE489/589]$ ";
		fflush(stdout);
		selret = select(head_socket + 1, &watch_list, NULL, NULL, NULL);
		if(selret < 0){
			cout<<"Selection Failed!\n";
		}
		if(selret > 0){
			for(sock_index=0; sock_index<=head_socket; sock_index+=1){
				if(FD_ISSET(sock_index, &watch_list)){
					if (sock_index == STDIN){
						char *cmd = (char*) malloc(sizeof(char)*CMD_SIZE);
						memset(cmd, '\0', CMD_SIZE);
						if(fgets(cmd, CMD_SIZE-1, stdin) == NULL){
							exit(EXIT_FAILURE);
						}
						if(strncmp(cmd, "AUTHOR", 6) == 0){
							display_author();
						}
						else if(strncmp(cmd, "IP", 2) == 0){
							display_ip_address();
						}
						else if(strncmp(cmd, "PORT", 4) == 0){
							display_port_number(port_number);
						}
						else if(strncmp(cmd, "LIST", 4) == 0){
							display_list_of_connected_clients();
						}
						else if(strncmp(cmd, "STATISTICS", 10) == 0){
							display_statistics_of_clients();
						}
						else if(strncmp(cmd, "BLOCKED", 7) == 0){

							char client_ip_address[40];
							memset(client_ip_address, '\0', 40);

							char* split = strtok(cmd, " ");
							split = strtok(NULL, "\n");
							strcpy(client_ip_address, split);

							if(is_client_present(client_ip_address) && check_ip_address(client_ip_address) == 1){

								display_list_of_blocked_clients(client_ip_address);
							}
							else{
								cout<<"Invalid IP or Client IP not in LIST\n";
								cse4589_print_and_log("[%s:ERROR]\n", "BLOCKED");
								cse4589_print_and_log("[%s:END]\n", "BLOCKED");
							}
						}
						else{
							cout<<"Invalid Command\n";
						}
					}
					else if(sock_index == socket_fd){

						struct sockaddr_in incoming_client;
						unsigned int incoming_client_len = sizeof(incoming_client);
						int client_fd = accept(socket_fd, (struct sockaddr *)&incoming_client, &incoming_client_len);

						if(client_fd < 0){
							cout<<"Accepting Failed\n";
						}

						cout<<"New Client Connected\n";

						FD_SET(client_fd, &master_list);
						client_node new_client = get_client_details(client_fd);
						connected_clients.push_back(new_client);
						sort(connected_clients.begin(), connected_clients.end(), sortbyportnumber);

						login_client_to_list(client_fd);

						if(client_fd > head_socket){
							head_socket = client_fd;
						}

						char *response = response_to_client();
						int response_length = strlen(response);

						if(sendall(client_fd, response, &response_length) == -1){
							cout<<"Sending Failed\n";
						}
					}
					else{
						char *buffer = (char*) malloc(sizeof(char)*BUFFER_SIZE);
						memset(buffer, '\0', BUFFER_SIZE);

						if(recv(sock_index, buffer, BUFFER_SIZE, 0) <= 0){
							close(sock_index);
							cout << "Client Disconnected!\n";

							FD_CLR(sock_index, &master_list);
							remove_client_from_list(sock_index);
						}
						else{
							if(strncmp(buffer, "EXIT", 4) == 0){
								close(sock_index);
								cout<<"Client Disconnected\n";

								FD_CLR(sock_index, &master_list);
								remove_client_from_list(sock_index);
							}
							else if(strncmp(buffer, "REFRESH", 7) == 0){
								char* response;
								response = response_to_client();
								int len_response = strlen(response);
								if(sendall(sock_index, response, &len_response) == -1){
								cout<<"Sending Failed\n";
								}
							}
							else if(strncmp(buffer, "SEND#", 5) == 0){

								char receiver_ip[40];
								char message[256];
								char relayed_message[CMD_SIZE];
								char buffer_message[CMD_SIZE];

								int receiver_socket_fd;

								memset(receiver_ip, '\0', 40);
								memset(message, '\0', 256);
								memset(relayed_message, '\0', CMD_SIZE);
								memset(buffer_message, '\0', CMD_SIZE);

								strcpy(buffer_message, buffer);

								char* split = strtok(buffer, "#");
								split = strtok(NULL, "#");
								strcpy(receiver_ip, split);
								split = strtok(NULL, "\n");
								strcpy(message, split);

								char* sender_ip = get_ip_address_from_socketfd(sock_index);

								receiver_socket_fd = get_socketfd_from_ip_address(receiver_ip);

								if(receiver_socket_fd == -1){
									cout<<"No Receiever Socket_ID in the LIST\n";
									cse4589_print_and_log("[%s:ERROR]\n", "RELAYED");
									cse4589_print_and_log("[%s:END]\n", "RELAYED");
								}

								strcat(relayed_message, "SEND#");
								strcat(relayed_message, sender_ip);
								strcat(relayed_message, "#");
								strcat(relayed_message, message);

								int message_length = strlen(relayed_message);

								update_sent_messages(sock_index);

								int receiver_logging_status = get_login_status_of_client(receiver_socket_fd);


								if(is_ip_blocked(receiver_ip, sender_ip)){
									cout<<"Sender IP is blocked by the receiver. Message not sent.\n";
									continue;
								}
								else if(receiver_logging_status == 0){
									cout<<"Receiver not Logged In\n";
									strcat(relayed_message, "#");
									put_msg_into_buffer(relayed_message, receiver_socket_fd);	
									continue;
								}								
								else{
									update_receive_messages(receiver_socket_fd);
									if(sendall(receiver_socket_fd, relayed_message, &message_length) == -1){
										cout<<"Message Sending Failed\n";
										cse4589_print_and_log("[%s:ERROR]\n", "RELAYED");
										cse4589_print_and_log("[%s:END]\n", "RELAYED");
									}
									else{
										cout<<endl;
										message_send_successful_from_server(sender_ip, receiver_ip, message);
									}
								}
							}
							else if(strncmp(buffer, "BROADCAST#", 10)==0){

								char message[512];
								memset(message, '\0', 512);

								char* split = strtok(buffer,"#");
								split = strtok(NULL, "\n");
								strcpy(message,split);

								char* sender_broad_ip = get_ip_address_from_socketfd(sock_index);

								update_sent_messages(sock_index);

								char broadcast_message[CMD_SIZE];

								memset(broadcast_message, '\0', CMD_SIZE);

								strcat(broadcast_message, "BROADCAST#");
								strcat(broadcast_message, sender_broad_ip);
								strcat(broadcast_message, "#");
								strcat(broadcast_message, message);

								int broadcast_message_length = strlen(broadcast_message);

								for(const auto& client : connected_clients){
			
									int receiver_socket_fd = client.socket_id;
									char* receiver_ip = get_ip_address_from_socketfd(receiver_socket_fd);
									int receiver_loggin_status = client.logging_status;

									if(strcmp(receiver_ip, sender_broad_ip) != 0 && receiver_loggin_status == 1){

										if(is_ip_blocked(receiver_ip, sender_broad_ip)){
											cout<<"Sender IP is blocked by the receiver. Message not sent\n";
											continue;
										}
										else{
											update_receive_messages(receiver_socket_fd);
											if(sendall(receiver_socket_fd, broadcast_message, &broadcast_message_length) == -1){
												cout<<"Message Sending Failed\n";
												cse4589_print_and_log("[%s:ERROR]\n", "RELAYED");
												cse4589_print_and_log("[%s:END]\n", "RELAYED");
											}
											else{
												cout<<endl;
												cse4589_print_and_log("[%s:SUCCESS]\n", "RELAYED");
												cse4589_print_and_log("msg from:%s, to:%s\n", sender_broad_ip, "255.255.255.255");
												cse4589_print_and_log("[msg]:%s\n", message);
												cse4589_print_and_log("[%s:END]\n", "RELAYED");
											}
										}
									}
									else if(strcmp(receiver_ip, sender_broad_ip) != 0 && receiver_loggin_status == 0){
										if(is_ip_blocked(receiver_ip, sender_broad_ip)){
											cout<<"Sender IP is blocked by the receiver. Message not sent\n";
											continue;
										}
										else{
											cout<<"Receiver not Logged In\n";
											strcat(broadcast_message, "#");
											put_msg_into_buffer(broadcast_message, receiver_socket_fd);
											continue;
										}
									}
								}
							}
							else if(strncmp(buffer, "BLOCK#", 6) == 0){

								char block_client_ip[40];
								memset(block_client_ip, '\0', 40);

								char* split = strtok(buffer, "#");
								split = strtok(NULL, "\n");
								strcpy(block_client_ip, split);

								char* blocking_client_ip = get_ip_address_from_socketfd(sock_index);

								int result = block_client(blocking_client_ip, block_client_ip);

								if(result == 1){

									char msg1[13] = "BLOCKED_DONE";
									int length1 = strlen(msg1);

									if(sendall(sock_index, msg1, &length1) == -1){
										cout<<"Failed Sending Block Done Request to Client Back\n";
									}
									else{
										cout<<"Successfully Sent Block Done Request to Client Back\n";
									}
								}
								else if (result == 0){

									char msg2[16] = "BLOCKED_NOTDONE";
									int length2 = strlen(msg2);
									if(sendall(sock_index, msg2, &length2) == -1){
										cout<<"Failed Sending Block NotDone Request to Client Back\n";
									}
									else{
										cout<<"Successfully Sent Block NotDone Request to Client Back\n";
									}
								}	
							}
							else if(strncmp(buffer, "UNBLOCK#", 8) == 0){

								char block_client_ip[40];
								memset(block_client_ip, '\0', 40);

								char* split = strtok(buffer, "#");
								split = strtok(NULL, "\n");
								strcpy(block_client_ip, split);

								char* blocking_client_ip = get_ip_address_from_socketfd(sock_index);

								int result = unblock_client(blocking_client_ip, block_client_ip);

								if(result == 1){

									char msg1[15] = "UNBLOCKED_DONE";
									int length1 = strlen(msg1);

									if(sendall(sock_index, msg1, &length1) == -1){
										cout<<"Failed Sending Unblock Done Request to Client Back\n";
									}
									else{
										cout<<"Successfully Sent Unblock Done Request to Client Back\n";
									}
								}
								else if (result == 0){

									char msg2[18] = "UNBLOCKED_NOTDONE";
									int length2 = strlen(msg2);
									if(sendall(sock_index, msg2, &length2) == -1){
										cout<<"Failed Sending Unblock NotDone Request to Client Back\n";
									}
									else{
										cout<<"Successfully Sent Unblock NotDone Request to Client Back\n";
									}
								}	
							}
							else if(strncmp(buffer, "LOGOUT", 6) == 0){

								logout_client_from_list(sock_index);
								cout<<"A Client LOGGED OUT\n";
							}
							else if(strncmp(buffer, "LOGIN_AGAIN", 11) == 0){

								login_client_to_list(sock_index);

								for(const auto& client : connected_clients){

									if (client.socket_id == sock_index){

										for(const auto& element : client.buffer_list){

											char relayed_message[BUFFER_SIZE];
											memset(relayed_message, '\0', BUFFER_SIZE);
											strcat(relayed_message, element.command);
											strcat(relayed_message, element.senderIP);
											strcat(relayed_message, element.message);
											int message_length = strlen(relayed_message);

											update_receive_messages(sock_index);

											if(sendall(sock_index, relayed_message, &message_length) == -1){

												cout<<"Message Sending Failed\n";
												cse4589_print_and_log("[%s:ERROR]\n", "RELAYED");
												cse4589_print_and_log("[%s:END]\n", "RELAYED");
											}
											else{
												cout<<endl;
												char* receiverIP = get_ip_address_from_socketfd(sock_index);
												char* sender_ip = strtok(element.senderIP,":");
												char* message = strtok(element.message,"#");
												if(strncmp(element.command, "BROADCAST:" ,10) == 0){
													receiverIP = "255.255.255.255";
												}
												message_send_successful_from_server(sender_ip, receiverIP, message);
											}
										}
									}
								}
								cout<<"A Client Logged IN Again\n";
							}
						}
						fflush(stdout);
						free(buffer);
					}
				}
			}
		}
	}
}

/*
@reference PA1 demo code client.c and beej's guide
Function for client interface*/
void client_interface(int socket_fd, int port_number){

	int check = 1;

	int login_status = 0; //0 for !Logged In and 1 for Logged In
	int exit_status = 0; //0 for !Exit and 1 for Exit
	int head_socket, selret, sock_index;
	fd_set watch_list, master_list;
	FD_ZERO(&watch_list);
	FD_ZERO(&master_list);
	FD_SET(STDIN, &master_list);
	head_socket = STDIN;

	while(TRUE){
		memcpy(&watch_list, &master_list, sizeof(master_list));
		cout << "\n[PA1-Client@CSE489/589]$ ";
		fflush(stdout);
		selret = select(head_socket+1, &watch_list, NULL, NULL, NULL);

		if (selret < 0){
			cout<<"Selection Failed\n";
			exit(EXIT_FAILURE);
		}
		if(selret > 0){
			for(sock_index=0; sock_index<=head_socket; sock_index+=1){
				if(FD_ISSET(sock_index, &watch_list)){
					if(sock_index == STDIN){
						char *cmd = (char*) malloc(sizeof(char)*CMD_SIZE);
						memset(cmd, '\0', CMD_SIZE);
						if(fgets(cmd, CMD_SIZE-1, stdin) == NULL){
							exit(EXIT_FAILURE);
						}
						if(strncmp(cmd, "AUTHOR", 6) == 0){
							display_author();
						}
						else if(strncmp(cmd, "IP", 2) == 0){
							display_ip_address();
						}
						else if(strncmp(cmd, "PORT", 4)== 0){
							display_port_number(port_number);
						}
						else if(strncmp(cmd, "LIST", 4) == 0){
							if(login_status == 1){
								display_list_of_connected_clients();
							}
							else{
								cout<<"Login First\n";
							}
						}
						else if(strncmp(cmd, "REFRESH", 7) == 0){
							if(login_status == 1){
								if(refresh_list_of_connected_clients(socket_fd) == 0){
									cse4589_print_and_log("[REFRESH:ERROR]\n");
								}
								else{
									cse4589_print_and_log("[REFRESH:SUCCESS]\n");
								}
								cse4589_print_and_log("[REFRESH:END]\n");
							}
							else{
								cout<<"Login First\n";
							}	
						}
						else if(strncmp(cmd, "EXIT", 4) == 0){
							exit_status=1;
							if(login_status == 1){
								if(exit_from_connected_clients_list(socket_fd) == 0){
									cse4589_print_and_log("[EXIT:ERROR]\n");
									exit_status=0;
								}
								else{
									cse4589_print_and_log("[EXIT:SUCCESS]\n");
								}
							}
							else{
								cse4589_print_and_log("[EXIT:SUCCESS]\n");	
							}
							cse4589_print_and_log("[EXIT:END]\n");
							if(exit_status == 1){
								exit(EXIT_SUCCESS);
							}
						}
						else if(strncmp(cmd, "LOGIN", 5) == 0){
							if(login == 1){

								cout<<"Already Logged In\n";
								cse4589_print_and_log("[LOGIN:ERROR]\n");
								cse4589_print_and_log("[LOGIN:END]\n");
							}
							else if(login_status == 0 && check == 1){

								check = 0;
								login = 1;

								if(client_login(socket_fd, cmd) == 0){
									cse4589_print_and_log("[LOGIN:ERROR]\n");
									cse4589_print_and_log("[LOGIN:END]\n");
								}
								else{
									login_status = 1;
									FD_SET(socket_fd, &master_list);
									if (socket_fd > head_socket){
										head_socket = socket_fd;
									}
									cse4589_print_and_log("[LOGIN:SUCCESS]\n");
									cse4589_print_and_log("[LOGIN:END]\n");
								}
							}
							else if(login_status == 0 && check == 0){
								
								login_status = 1;
								send_relogin_details_to_server(socket_fd);
							}
						}
						else if(strncmp(cmd, "SEND", 4) == 0){
							if(login_status == 0){
								cout<<"Login First\n";
								cse4589_print_and_log("[%s:ERROR]\n", "SEND");
								cse4589_print_and_log("[%s:END]\n", "SEND");
							}
							else{
								send_details_to_server(socket_fd,cmd);
							}
						}
						else if(strncmp(cmd, "BROADCAST", 9) == 0){
							if(login_status == 0){
								cout<<"Login First\n";
								cse4589_print_and_log("[%s:ERROR]\n", "SEND");
								cse4589_print_and_log("[%s:END]\n", "SEND");
							}
							else{
								send_broadcast_details_to_server(socket_fd,cmd);
							}
						}
						else if(strncmp(cmd, "LOGOUT", 6) == 0){
							if(login_status == 0){
								cout<<"Already Logged Out\n";
								cse4589_print_and_log("[LOGOUT:ERROR]\n");
							}
							else{
								check = 0;
								login = 0;
								if(logout_from_connected_clients_list(socket_fd) == 0){
									cse4589_print_and_log("[LOGOUT:ERROR]\n");
								}
								else{
									cse4589_print_and_log("[LOGOUT:SUCCESS]\n");
									login_status=0;
								}
							}
							cse4589_print_and_log("[LOGOUT:END]\n");
						}
						else if(strncmp(cmd, "BLOCK", 5) == 0){
							if(login_status == 0){
								cout<<"Login First\n";
								cse4589_print_and_log("[%s:ERROR]\n", "BLOCK");
								cse4589_print_and_log("[%s:END]\n", "BLOCK");
							}
							else if(login_status == 1){

								char client_ip_address[40];
								memset(client_ip_address, '\0', 40);

								char* split = strtok(cmd, " ");
								split = strtok(NULL, "\n");
								strcpy(client_ip_address, split);

								if(is_client_present(client_ip_address) && check_ip_address(client_ip_address) == 1){

									send_block_details_to_server(socket_fd, client_ip_address);
								}
								else{
									cout<<"Invalid IP or Client IP not in LIST\n";
									cse4589_print_and_log("[%s:ERROR]\n", "BLOCK");
									cse4589_print_and_log("[%s:END]\n", "BLOCK");
								}
							}
						}
						else if(strncmp(cmd, "UNBLOCK", 7) == 0){
							if(login_status == 0){
								cout<<"Login First\n";
								cse4589_print_and_log("[%s:ERROR]\n", "UNBLOCK");
								cse4589_print_and_log("[%s:END]\n", "UNBLOCK");
							}
							else if(login_status == 1){

								char client_ip_address[40];
								memset(client_ip_address, '\0', 40);

								char* split = strtok(cmd, " ");
								split = strtok(NULL, "\n");
								strcpy(client_ip_address, split);

								if(is_client_present(client_ip_address) && check_ip_address(client_ip_address) == 1){

									send_unblock_details_to_server(socket_fd, client_ip_address);
								}
								else{
									cout<<"Invalid IP or Client IP not in LIST\n";
									cse4589_print_and_log("[%s:ERROR]\n", "UNBLOCK");
									cse4589_print_and_log("[%s:END]\n", "UNBLOCK");
								}
							}
						}
						else{
							cout<<"Invalid Command\n";
						}
					}
					else if(sock_index == socket_fd){
						char *buffer = (char*) malloc(sizeof(char)*BUFFER_SIZE);
						memset(buffer, '\0', BUFFER_SIZE);

						if(recv(sock_index, buffer, BUFFER_SIZE, 0) > 0){
							cout<<"Server Response :\n";

							if(strncmp(buffer, "RESPONSE#", 9) == 0){
								response_from_server(buffer);
							}

							else if(strncmp(buffer, "SEND#", 5) == 0){

								char sender_ip[40];
								char message[256];
								char received_relay[512];
								char final_message[512];

								memset(sender_ip, '\0', 40);
								memset(message, '\0', 256);
								memset(received_relay, '\0', 512);
								memset(final_message, '\0', 512);

								strcpy(received_relay, buffer);

								char* split = strtok(received_relay, "#");
								split = strtok(NULL, "#");
								strcpy(sender_ip, split);
								split = strtok(NULL, "\n");
								strcpy(message, split);

								message_received_successful(sender_ip, message);
							}
							else if(strncmp(buffer, "BROADCAST#", 10) == 0){

								char sender_ip[40];
								char broadcast_message[CMD_SIZE];
								memset(sender_ip, '\0', 40);
								memset(broadcast_message, '\0', CMD_SIZE);

								char* split = strtok(buffer, "#");
								split = strtok(NULL, "#");
								strcpy(sender_ip, split);
								split = strtok(NULL, "\n");
								strcpy(broadcast_message, split);

								message_received_successful(sender_ip, broadcast_message);
							}
							else if(strncmp(buffer, "BLOCKED_DONE", 12) == 0){

								cout<<"Successfully Blocked\n";
								cse4589_print_and_log("[%s:SUCCESS]\n", "BLOCK");
								cse4589_print_and_log("[%s:END]\n", "BLOCK");
							}
							else if(strncmp(buffer, "BLOCKED_NOTDONE", 15) == 0){

								cout<<"Client Already Blocked\n";
								cse4589_print_and_log("[%s:ERROR]\n", "BLOCK");
								cse4589_print_and_log("[%s:END]\n", "BLOCK");
							}
							else if(strncmp(buffer, "UNBLOCKED_DONE", 14) == 0){

								cout<<"Successfully Unblockedl\n";
								cse4589_print_and_log("[%s:SUCCESS]\n", "UNBLOCK");
								cse4589_print_and_log("[%s:END]\n", "UNBLOCK");
							}
							else if(strncmp(buffer, "UNBLOCKED_NOTDONE", 17) == 0){

								cout<<"Client Not Blocked\n";
								cse4589_print_and_log("[%s:ERROR]\n", "UNBLOCK");
								cse4589_print_and_log("[%s:END]\n", "UNBLOCK");
							}
							else if(strncmp(buffer, "SEND:", 5) == 0 || strncmp(buffer, "BROADCAST:", 10) == 0){

								char* token = strtok(buffer, "#");

								while(token != NULL){

									char* command;
									char* sender_ip;
									char* message;

									if(strncmp(token, "SEND:", 5) == 0){

										command = token + 5;

									}else if (strncmp(token, "BROADCAST:", 10) == 0){

										command = token + 10;

									}else{

										token = strtok(NULL, "#");
										continue;
									}
									char* colon_pos = strchr(command, ':');
									if(colon_pos != NULL){

										*colon_pos = '\0';
										sender_ip = command;
										message = colon_pos + 1;
										message_received_successful(sender_ip, message);
									}
									token = strtok(NULL, "#");	
								}
							}
						}
						fflush(stdout);
						free(buffer);
					}
				}
			}
		}
	}
}

//Function to display the AUTHOR
void display_author(){

	cse4589_print_and_log("[%s:SUCCESS]\n","AUTHOR");
	cse4589_print_and_log("I, %s, have read and understood the course academic integrity policy.\n", "aanilkum-yashdatt");
	cse4589_print_and_log("[%s:END]\n","AUTHOR");
}

//Function to display the PORT
void display_port_number(int port_number){

	cse4589_print_and_log("[%s:SUCCESS]\n","PORT");
	cse4589_print_and_log("PORT:%d\n",port_number);
	cse4589_print_and_log("[%s:END]\n","PORT");	
}


/*
@reference https://www.geeksforgeeks.org/udp-server-client-implementation-c/
@reference https://ubmnc.wordpress.com/2010/09/22/on-getting-the-ip-name-of-a-machine-for-chatty/
Function to display the IP
*/
void display_ip_address(){

	//Creating UDP socket
	int udp_socket = socket(AF_INET, SOCK_DGRAM, 0);
	if(udp_socket < 0){
		cout<<"Error : UDP socket creation failed\n";
		cse4589_print_and_log("[IP:ERROR]\n");
		cse4589_print_and_log("[IP:END]\n");
		return;
	}

	//Specifying socket address as Google's DNS server
	struct sockaddr_in server_address;
	memset(&server_address, 0, sizeof(server_address));
	server_address.sin_family = AF_INET;
	server_address.sin_addr.s_addr = inet_addr("8.8.8.8");

	//Connecting the socket
    if (connect(udp_socket, (const struct sockaddr*)&server_address, sizeof(server_address)) < 0){

		close(udp_socket);
        cout<<"Error : UDP socket connection failed\n";
		cse4589_print_and_log("[IP:ERROR]\n");
		cse4589_print_and_log("[IP:END]\n");
		return;
    }

	//Retrieving Local IP address
    struct sockaddr_in local_address;
    socklen_t addr_len = sizeof(local_address);
    if (getsockname(udp_socket, (struct sockaddr*)&local_address, &addr_len) < 0){
        close(udp_socket);
        cout<< "Error: Unable to get local IP address\n";
		cse4589_print_and_log("[IP:ERROR]\n");
		cse4589_print_and_log("[IP:END]\n");
        return;
    }

	//Converting IP address to string
	const char* ip_address = inet_ntoa(local_address.sin_addr);

	cse4589_print_and_log("[IP:SUCCESS]\n");
	cse4589_print_and_log("IP:%s\n",ip_address);
	cse4589_print_and_log("[IP:END]\n");

    //Close the UDP socket
    close(udp_socket);
}

/*
@reference beej's guide for geetppername and getnameinfo
Function to get the client details*/
client_node get_client_details(int socket_fd){

	struct sockaddr_in client_address;
	socklen_t client_address_length = sizeof(client_address);

	if(getpeername(socket_fd, (struct sockaddr *)&client_address, &client_address_length) == -1){
		cout<<"Peer Name Error\n";
		exit(EXIT_FAILURE);
	}
	char hostname[100];
	if(getnameinfo((struct sockaddr*) &client_address, client_address_length, hostname, sizeof(hostname), NULL, 0, AI_CANONNAME) == -1){
		cout<<"Hostname Error\n";
		exit(EXIT_FAILURE);
	}

	client_node client;
	client.socket_id = socket_fd;
	client.ip_address = string(inet_ntoa(client_address.sin_addr));
	client.host_name = string(hostname);
	client.port_number = ntohs(client_address.sin_port);
	client.sent_messages = 0;
	client.received_messages = 0;
	client.logging_status = 0;

	return client;

}

/*
@reference https://stackoverflow.com/questions/59668278/sorting-vector-of-vectors-without-comparator-or-lambda-function
Function to sort the vectore based on port number*/
bool sortbyportnumber(const client_node& client1, const client_node& client2){

    return client1.port_number < client2.port_number;
}
/*
Function to remove the client
*/
void remove_client_from_list(int sock_index){

	connected_clients.erase(remove_if(connected_clients.begin(), connected_clients.end(),
        [sock_index](const client_node& client){
            return client.socket_id == sock_index;
        }), connected_clients.end());
}

/*
@reference https://www.programiz.com/cpp-programming/library-function/cstring/strtok
Function to login client using the command
*/
int client_login(int socket_fd, char* cmd){

    strtok(cmd, " ");
    char *server_ip = strtok(NULL, " ");
    char *port_number = strtok(NULL, "\n");

    if(check_ip_address(server_ip) == 0 || check_port_number(port_number) == 0){

        cout << "Invalid server IP or port number provided." << endl;
        return 0;
    }

    int port = atoi(port_number);

    struct sockaddr_in server_details;
    memset(&server_details, 0, sizeof(server_details));
    server_details.sin_family = AF_INET;
    server_details.sin_port = htons(port);

	inet_pton(AF_INET, server_ip, &server_details.sin_addr);

    if(connect(socket_fd, (struct sockaddr *)&server_details, sizeof(server_details)) < 0){

        cout<<"Connection Failed\n";
        return 0;
    }

    cout << "Connected to server at " << server_ip << " on port " << port << endl;

    return socket_fd;
}


/*@reference https://www.ibm.com/docs/en/zos/2.3.0?topic=lf-inet-pton-convert-internet-address-format-from-text-binary*/
int check_ip_address(char *ip){

	struct sockaddr_in server_address;
	int res = inet_pton(AF_INET, ip, &(server_address.sin_addr));
	if(res > 0){
		return 1;
	}
	return 0;
}

int check_port_number(char *port){

    int port_length = strlen(port);

    for (int index = 0; index < port_length-1; index+= 1){

        if (!isdigit(port[index])) {
            return 0;
        }
    }
    int port_number = atoi(port);
	if (port_number >= 0 && port_number <= 65535) {
		return 1;
	}
	return 0;
}

void display_list_of_connected_clients(){

	cse4589_print_and_log("[LIST:SUCCESS]\n");
	for(int i=0; i <connected_clients.size(); i+=1){
		cse4589_print_and_log("%-5d%-35s%-20s%-8d\n", i+1, connected_clients[i].host_name.c_str(), connected_clients[i].ip_address.c_str(), connected_clients[i].port_number);
	}
	cse4589_print_and_log("[LIST:END]\n");
}

int refresh_list_of_connected_clients(int sockfd){
	
	char msg[8] = "REFRESH";

	int len = strlen(msg);
	if (sendall(sockfd, msg, &len) == -1) {
		return 0;
	}
	return 1;
}

int exit_from_connected_clients_list(int sockfd){

	char msg[5] = "EXIT";
	int len = strlen(msg);
	if(sendall(sockfd, msg, &len) == -1) {

		return 0;
	}
	return 1;
}

/* @reference  Section 7.4 Beej Guide*/
int sendall(int s, char *buf, int *len){

	int total = 0;        // how many bytes we've sent
    int bytesleft = *len; // how many we have left to send
    int n;

    while(total < *len) {
        n = send(s, buf+total, bytesleft, 0);
        if (n == -1) { break; }
        total += n;
        bytesleft -= n;
    }

    *len = total; // return number actually sent here

    return n==-1?-1:0; // return -1 on failure, 0 on success
}


/*Function to send response to the client as LIST of connected clients*/

char* response_to_client() {

    size_t total_length = 10;
    for (const auto& node : connected_clients) {
        total_length += std::to_string(node.port_number).length() + node.ip_address.length() + node.host_name.length() + 3; // 3 for two commas and a semicolon
    }
    char* response = new char[total_length];
    strcpy(response, "RESPONSE#");

    for (const auto& node : connected_clients) {
        strcat(response, std::to_string(node.port_number).c_str());
        strcat(response, ":");
        strcat(response, node.ip_address.c_str());
        strcat(response, ":");
        strcat(response, node.host_name.c_str());
        strcat(response, "#");
    }
    return response;
}

/*@reference https://www.geeksforgeeks.org/strtok-strtok_r-functions-c-examples/
Function to split the incoming list from the server and updating the 
vector list at client end*/
void response_from_server(char *buffer) {

	connected_clients.clear();

    char *outer_token;
    char *outer_end_str;

    outer_token = strtok_r(buffer, "#", &outer_end_str);

    while (outer_token != NULL) {
        char *inner_token;
        char *inner_end_str;
        inner_token = strtok_r(outer_token, ":", &inner_end_str);
        if (inner_token != NULL) {
            struct client_node temp;
            temp.port_number = atoi(inner_token);
            inner_token = strtok_r(NULL, ":", &inner_end_str);
            if (inner_token != NULL) {
                temp.ip_address = string(inner_token);
                inner_token = strtok_r(NULL, ":", &inner_end_str);
                if (inner_token != NULL) {
                    temp.host_name = string(inner_token);
                    connected_clients.push_back(temp);
                }
            }
        }
        outer_token = strtok_r(NULL, "#", &outer_end_str);
    }
}


/* Function to send details to the server for SEND command 
in the form SEND#ip_address#message */
void send_details_to_server(int socket_fd, char* cmd){

	char command[10];
	char ip_address[40];
	char message[256];
	char sending_command[CMD_SIZE];

	memset(command, '\0', 10);
	memset(ip_address, '\0', 40);
	memset(message, '\0', 256);
	memset(sending_command, '\0', CMD_SIZE);

	char* split = strtok(cmd, " ");
    strcpy(command, split);
    split = strtok(NULL, " ");
    strcpy(ip_address, split);

	if(ip_address == NULL){

		cout<<"Enter IP Address\n";
		cse4589_print_and_log("[%s:ERROR]\n", "SEND");
		cse4589_print_and_log("[%s:END]\n", "SEND");
	}

    split = strtok(NULL, "\n");
    strcpy(message, split);

	int message_length = strlen(message);

	if(message_length < 1 || message_length >256){
		cout<<"Message Length Invalid\n";
		cse4589_print_and_log("[%s:ERROR]\n", "SEND");
		cse4589_print_and_log("[%s:END]\n", "SEND");
	}

	strcat(sending_command, "SEND#");
	strcat(sending_command, ip_address);
	strcat(sending_command, "#");
	strcat(sending_command, message);

	int length = strlen(sending_command);

	if(is_client_present(ip_address) && check_ip_address(ip_address) == 1){

		if(sendall(socket_fd, sending_command, &length) == -1){
			cout<<"Error in Sending the Message\n";
			cse4589_print_and_log("[%s:ERROR]\n", "SEND");
			cse4589_print_and_log("[%s:END]\n", "SEND");
		}
		else{
			cout<<"\nMessage Sent Successfully\n";
			cse4589_print_and_log("[%s:SUCCESS]\n", "SEND");
			cse4589_print_and_log("[%s:END]\n", "SEND");
		}
	}
	else{
		cout<<"Enter Valid IP Address or Client IP NA in LIST\n";
		cse4589_print_and_log("[%s:ERROR]\n", "SEND");
		cse4589_print_and_log("[%s:END]\n", "SEND");
	}
}

/* Function to check if the client is present in the LIST or not */
bool is_client_present(const string& target_ip){
    for (const auto& client : connected_clients){
        if(client.ip_address == target_ip){
            return true;
        }
    }
    return false;
}

/* Function to get IP address based on socket_fd */
char* get_ip_address_from_socketfd(int sock_index){

	for(const auto& client : connected_clients){

        if(client.socket_id == sock_index){
            char* ip_address = new char[client.ip_address.length() + 1];
            strcpy(ip_address, client.ip_address.c_str());
            return ip_address;
        }
    }
    cout<<"No IP Found\n";
}

/* Function to get socket_fd based on IP address */
int get_socketfd_from_ip_address(char* receiver_ip){

    for(const auto& client : connected_clients){
        if(client.ip_address == receiver_ip){
            return client.socket_id;
        }
    }
    return -1;
}

/* Function to send successful relay of message from the server */
void message_send_successful_from_server(char* from_client_ip, char * to_client_ip, char * msg){

	cse4589_print_and_log("[%s:SUCCESS]\n", "RELAYED");
	cse4589_print_and_log("msg from:%s, to:%s\n", from_client_ip, to_client_ip);
	cse4589_print_and_log("[msg]:%s\n", msg);
	cse4589_print_and_log("[%s:END]\n", "RELAYED");

}

/* Function to send successful receive message from the server */
void message_received_successful(char* client_ip, char * msg){

	cse4589_print_and_log("[%s:SUCCESS]\n", "RECEIVED");
	cse4589_print_and_log("msg from:%s\n", client_ip);
	cse4589_print_and_log("[msg]:%s\n", msg);
	cse4589_print_and_log("[%s:END]\n", "RECEIVED");

}

/* Function to update sent_messages of a client */
void update_sent_messages(int sock_index){

    for(auto& client : connected_clients){
        if (client.socket_id == sock_index){
            client.sent_messages += 1;
            break;
        }
    }
}

/* Function to update received_messages of a client */
void update_receive_messages(int receiver_socket_fd){

    for(auto& client : connected_clients){
        if (client.socket_id == receiver_socket_fd){
            client.received_messages += 1;
            break;
        }
    }
}

/* Function to display statistics sorted by port number */
void display_statistics_of_clients() {

    cse4589_print_and_log("[STATISTICS:SUCCESS]\n");

    int list_id = 1;
    for(const auto& client : connected_clients){

        string status = (client.logging_status == 1)?"logged-in":"logged-out";

        cse4589_print_and_log("%-5d%-35s%-8d%-8d%-8s\n", list_id++, client.host_name.c_str(), client.sent_messages, client.received_messages, status.c_str());
    }
    cse4589_print_and_log("[STATISTICS:END]\n");
}

/* Function to send LOGOUT request to the server */
int logout_from_connected_clients_list(int socket_fd){

	char msg[7] = "LOGOUT";
	int len = strlen(msg);

	if(sendall(socket_fd, msg, &len) == -1) {

		return 0;
	}
	return 1;
}

/* Function to change logging_status of client when logged in */
void login_client_to_list(int client_fd){

	for(auto& client : connected_clients){

		if (client.socket_id == client_fd){
			client.logging_status = 1;
			break;
		}
	}
}

/* Function to change logging_status of client when logged out */
void logout_client_from_list(int sock_index){

	for(auto& client : connected_clients){
		if(client.socket_id == sock_index){
			client.logging_status = 0;
			break;
		}
	}
}

/* Function to send broadcast details to the server in the form 
BROADCAST#message */
void send_broadcast_details_to_server(int socket_fd, char* cmd){

	char message[512];
	char broadcast_message_to_server[CMD_SIZE];

	memset(message, '\0', 512);
	memset(broadcast_message_to_server, '\0', CMD_SIZE);

	char* split = strtok(cmd, " ");
	split = strtok(NULL,"\n");
	strcpy(message, split);

	int message_length = strlen(message);

	if (message_length < 1 || message_length > 256){

		cse4589_print_and_log("[%s:ERROR]\n", "SEND");
		cse4589_print_and_log("[%s:END]\n", "SEND");
	}

	strcat(broadcast_message_to_server, "BROADCAST#");
	strcat(broadcast_message_to_server, message);

	int length = strlen(broadcast_message_to_server);

	if(sendall(socket_fd, broadcast_message_to_server, &length) == -1){

		cout<<"Error in Sending the Message\n";
		cse4589_print_and_log("[%s:ERROR]\n", "SEND");
		cse4589_print_and_log("[%s:END]\n", "SEND");
	}
	else{
		cout<<"Message Sent Successfully\n";
		cse4589_print_and_log("[%s:SUCCESS]\n", "SEND");
		cse4589_print_and_log("[%s:END]\n", "SEND");
	}
 }


/* Function to get logging_status of the client based on the socket_fd */
int get_login_status_of_client(int socket_fd){

	for(auto& client : connected_clients){

		if(client.socket_id == socket_fd){

			return client.logging_status;
		}
	}
	return 0;
 }

/* Function to send block details to the server in the form
BLOCK#receiver_ip */
void send_block_details_to_server(int socket_fd, char* receiver_ip){

	char block_to_server[128];
	memset(block_to_server, '\0', 128);

	strcat(block_to_server, "BLOCK#");
	strcat(block_to_server, receiver_ip);

	int length = strlen(block_to_server);

	if(sendall(socket_fd, block_to_server, &length) == -1){

		cout<<"Error in Sending the Message\n";
		cse4589_print_and_log("[%s:ERROR]\n", "BLOCK");
		cse4589_print_and_log("[%s:END]\n", "BLOCK");
	}
	else{
		cout<<"\nClient Block Request Successfully Sent to Server\n";
	}
}

/* Function to send unblock details to the server in the form
UNBLOCK#receiver_ip */
void send_unblock_details_to_server(int socket_fd, char* receiver_ip){

	char unblock_to_server[128];
	memset(unblock_to_server, '\0', 128);

	strcat(unblock_to_server, "UNBLOCK#");
	strcat(unblock_to_server, receiver_ip);

	int length = strlen(unblock_to_server);

	if(sendall(socket_fd, unblock_to_server, &length) == -1){

		cout<<"Error in Sending the Message\n";
		cse4589_print_and_log("[%s:ERROR]\n", "UNBLOCK");
		cse4589_print_and_log("[%s:END]\n", "UNBLOCK");
	}
	else{
		cout<<"\nClient Unblock Request Successfully Sent to Server\n";
	}
}


/* Function to add the client to the block list of the client who wants to block also 
check if the client is already blcoked */
int block_client(const string& blockingIP, const string& blockedIP){

	// To find the IP address of blocking client in the list 
    auto blockingClient = find_if(connected_clients.begin(), connected_clients.end(),
        [&blockingIP](const client_node& client) { return client.ip_address == blockingIP; });

	// To find the IP address of blocked client in the list 
    auto blockedClient = find_if(connected_clients.begin(), connected_clients.end(),
        [&blockedIP](const client_node& client) { return client.ip_address == blockedIP; });

    if(blockingClient != connected_clients.end() && blockedClient != connected_clients.end()){

        if(blockingClient->blocked_clients.find(blockedIP) != blockingClient->blocked_clients.end()){
            cout<<"Client with IP address : "<<blockingIP<<" has already blocked client with IP address : "<<blockedIP<<endl;
            return 0;
        }
        blockingClient->blocked_clients.insert(blockedIP);
        cout<<"Client with IP address : "<<blockingIP<<"successfully blocked client with IP address : "<<blockedIP<<endl;
        return 1;
    }
	else{
        cout<<"Invalid IP address or client not found"<<endl;
        return 0;
    }
}

/* Function to remove the client from the block list of the client who wants to unblock also 
check if the client is not blocked */
int unblock_client(const string& blockingIP, const string& blockedIP){

	// To find the IP address of blocking client in the list 
    auto blockingClient = find_if(connected_clients.begin(), connected_clients.end(),
        [&blockingIP](const client_node& client) { return client.ip_address == blockingIP; });

	// To find the IP address of blocked client in the list
    auto blockedClient = find_if(connected_clients.begin(), connected_clients.end(),
        [&blockedIP](const client_node& client) { return client.ip_address == blockedIP; });

    if(blockingClient != connected_clients.end() && blockedClient != connected_clients.end()){

        auto it = blockingClient->blocked_clients.find(blockedIP);
        if(it != blockingClient->blocked_clients.end()){
            blockingClient->blocked_clients.erase(it);
            cout<<"Client with IP address : "<<blockingIP<<" successfully unblocked client with IP address : "<<blockedIP<<endl;
            return 1;
        } 
		else {
            cout<<"Client with IP address : " <<blockingIP<<"has not blocked client with IP address : "<<blockedIP<<endl;
            return 0;
        }
    } 
	else{
        cout<<"Invalid IP address or client not found"<<endl;
        return 0;
    }
}

/* Function to display the list of BLOCKED clients on the server end sorted by their
port number */
void display_list_of_blocked_clients(const string& client_ip){
	
    auto i = find_if(connected_clients.begin(), connected_clients.end(), [&](const client_node& client){
        return client.ip_address == client_ip;
    });
    const auto& blockedClients = i->blocked_clients;
    if(blockedClients.empty()){

        cout<<"No clients are blocked by the specified IP address"<<endl;
		return;

    }
    vector<client_node> sortedBlockedClients;
    for(const auto& client : connected_clients){
        if(blockedClients.find(client.ip_address) != blockedClients.end()){
            sortedBlockedClients.push_back(client);
        }
    }
    sort(sortedBlockedClients.begin(), sortedBlockedClients.end(), sortbyportnumber);

    cse4589_print_and_log("[BLOCKED:SUCCESS]\n");
    int count = 0;
    for(const auto& client : sortedBlockedClients){
        count++;
        cse4589_print_and_log("%-5d%-35s%-20s%-8d\n", count, client.host_name.c_str(), client.ip_address.c_str(), client.port_number);
    }
    cse4589_print_and_log("[BLOCKED:END]\n");
	return;
}

/* Function to check if the client is blocked */
bool is_ip_blocked(const char* receiver_ip, const char* sender_ip){

    for(const auto& client : connected_clients){
        if(strcmp(client.ip_address.c_str(), receiver_ip) == 0){
            if(client.blocked_clients.find(sender_ip) != client.blocked_clients.end()){
                return true;
            }
            break;
        }
    }
    return false;
}

/* Function to send relogin details to the server */
void send_relogin_details_to_server(int socket_fd){

	char msg[12] = "LOGIN_AGAIN";
	int len = strlen(msg);

	if(sendall(socket_fd, msg, &len) == -1) {
		cout<<"Login Again Request Failed\n";
	}
	else{
		cse4589_print_and_log("[LOGIN:SUCCESS]\n");
		cse4589_print_and_log("[LOGIN:END]\n");
	}
}

/* Function to store buffer message in the list int the form
COMMAND:send_ipaddress:message# */
void put_msg_into_buffer(char* relayed_message, int receiver_socket_fd){

	for(auto& client : connected_clients){

		if (client.socket_id == receiver_socket_fd){

			char cmd[15];
			char sender_ip[40];
			char message[256];
			char received_relay[CMD_SIZE];
			memset(cmd, '\0', 15);
			memset(sender_ip, '\0', 40);
			memset(message, '\0', 256);
			memset(received_relay, '\0', CMD_SIZE);

			strcpy(received_relay, relayed_message);
			char* split = strtok(received_relay, "#");
			strcpy(cmd,split);
			strcat(cmd,":");
			split = strtok(NULL, "#");
			strcpy(sender_ip,split);
			strcat(sender_ip,":");
			split = strtok(NULL, "#");
			strcpy(message, split);
			strcat(message,"#");

			struct buffer_node node;
			node.command = strdup(cmd);
			node.senderIP = strdup(sender_ip);
			node.message = strdup(message);
			client.buffer_list.push_back(node);
		}
	} 
}